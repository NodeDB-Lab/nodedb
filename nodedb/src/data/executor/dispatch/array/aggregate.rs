// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::Aggregate` handler.
//!
//! Cross-tile reduction with optional group-by-dim. The tile-local
//! reducers in `nodedb-array::query::aggregate` produce
//! `AggregateResult` partials that merge exactly across tiles (Mean
//! carries `(sum, count)`); we fold them here and finalize once.

use std::collections::{BTreeMap, HashMap};

use nodedb_array::query::aggregate::{
    AggRead, AggregateResult, GroupAggregate, aggregate_attr, group_by_dim,
};
use nodedb_array::query::region::{ArrayRegion, filter_region_owned};
use nodedb_array::schema::ArraySchema;
use nodedb_array::segment::TilePayload;
use nodedb_array::types::ArrayId;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_cluster::distributed_array::ArrayAggGroupKey;
use nodedb_cluster::distributed_array::merge::ArrayAggPartial;
use nodedb_types::array_route::shard_bucket_admits;
use nodedb_types::{ShardBucket, SurrogateBitmap};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeParams;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;
use nodedb_physical::physical_plan::ArrayReducer;

use super::aggregate_helpers::{
    AggCell, AggRow, agg_result_to_partial, apply_surrogate_filter, coord_to_agg_cell,
    coord_to_group_key, encode_agg_rows, encode_bitemporal_agg_partial, map_reducer, result_rows,
    unwrap_sparse,
};

/// Aggregate query parameters bundled to avoid exceeding the 7-argument limit.
pub(in crate::data::executor) struct AggParams<'a> {
    pub array_id: &'a ArrayId,
    pub attr_idx: u32,
    pub reducer: ArrayReducer,
    pub group_by_dim_idx: i32,
    pub cell_filter: Option<&'a SurrogateBitmap>,
    pub return_partial: bool,
    /// Optional shard bucket. Only tiles whose key routes to it contribute.
    pub shard_bucket: Option<ShardBucket>,
    /// System-time ordinal cutoff. `None` = live read.
    pub system_as_of: Option<i64>,
    /// Bitemporal valid-time point. `None` = no valid-time filter.
    pub valid_at_ms: Option<i64>,
    /// True for a live read and a transaction snapshot read: the
    /// transaction's staged cells fold into the result, and no horizon
    /// summary row is appended for the system cut.
    pub merge_overlay: bool,
    /// zerompk-encoded [`ArrayRegion`]. Empty = the whole array.
    pub region_msgpack: &'a [u8],
    /// Reduce `raw * scale + offset` for an attr with a scale or offset.
    pub physical: bool,
}

/// Bundled inputs for [`CoreLoop::collect_agg_tiles`].
struct AggTileScan<'a> {
    array_id: &'a ArrayId,
    schema: &'a ArraySchema,
    shard_bucket: Option<ShardBucket>,
    system_as_of: Option<i64>,
    valid_at_ms: Option<i64>,
    /// The transaction whose staged cells merge into the scan, or `None`
    /// for an autocommit read, a distributed partial, or a temporal read.
    overlay_txn: Option<TxnId>,
    /// Only cells inside it contribute. `None` = the whole array.
    region: Option<&'a ArrayRegion>,
}

/// Bundled inputs for [`CoreLoop::reduce_and_encode_agg`] — keeps the kernel
/// to a single argument and avoids the 7-argument clippy lint.
struct AggEmit<'a> {
    task: &'a ExecutionTask,
    schema: &'a ArraySchema,
    all_tiles: Vec<TilePayload>,
    attr_idx: u32,
    reducer: ArrayReducer,
    group_by_dim_idx: i32,
    cell_filter: Option<&'a SurrogateBitmap>,
    return_partial: bool,
    /// Below-horizon signal computed by the tile scan (always `false` for
    /// non-temporal current-state reads).
    truncated_before_horizon: bool,
    /// When `true`, surface `truncated_before_horizon` as a trailing
    /// `{"truncated_before_horizon": bool}` summary row. Only set for temporal
    /// queries — the signal is meaningless for current-state reads, and
    /// emitting it there would change the long-standing non-temporal row shape.
    emit_horizon: bool,
    physical: bool,
}

impl CoreLoop {
    pub(in crate::data::executor) fn dispatch_array_aggregate(
        &mut self,
        task: &ExecutionTask,
        p: AggParams<'_>,
    ) -> Response {
        let AggParams {
            array_id,
            attr_idx,
            reducer,
            group_by_dim_idx,
            cell_filter,
            return_partial,
            shard_bucket,
            system_as_of,
            valid_at_ms,
            merge_overlay,
            region_msgpack,
            physical,
        } = p;
        if let Err(resp) = self.ensure_array_open(task, array_id) {
            return resp;
        }
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let region: Option<ArrayRegion> = if region_msgpack.is_empty() {
            None
        } else {
            match zerompk::from_msgpack(region_msgpack) {
                Ok(r) => Some(r),
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array aggregate region decode: {e}"),
                        },
                    );
                }
            }
        };

        let schema = match self.array_engine.store(array_id) {
            Ok(store) => store.schema().clone(),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array '{}' not open: {e}", array_id.name),
                    },
                );
            }
        };

        // Resolve the tile set + below-horizon signal uniformly across temporal
        // and current-state reads. The two differ only in how tiles are sourced;
        // the reduce/encode kernel below is identical for both.
        // A transaction snapshot reads at an ordinal, but reports like a live
        // read: it reads the transaction's view, not committed history.
        let temporal = (system_as_of.is_some() && !merge_overlay) || valid_at_ms.is_some();
        // Read-your-own-writes folds the transaction's overlay into this
        // shard's result, for the finalizing single-node read and for the
        // distributed partial alike. Each shard's overlay holds only the
        // cells partitioned to that shard, and `collect_agg_tiles` applies
        // the shard's `shard_bucket` to overlay tiles as to base tiles, so
        // folding them into the shard's partial counts every staged cell
        // exactly once at the coordinator's merge. `AS OF SYSTEM TIME` is a
        // snapshot of committed history and skips the overlay.
        let overlay_txn = if merge_overlay {
            task.request.txn_id
        } else {
            None
        };
        let (all_tiles, truncated_before_horizon) = match self.collect_agg_tiles(AggTileScan {
            array_id,
            schema: &schema,
            shard_bucket,
            system_as_of,
            valid_at_ms,
            overlay_txn,
            region: region.as_ref(),
        }) {
            Ok(v) => v,
            Err(detail) => {
                return self.response_error(task, ErrorCode::Internal { detail });
            }
        };

        self.reduce_and_encode_agg(AggEmit {
            task,
            schema: &schema,
            all_tiles,
            attr_idx,
            reducer,
            group_by_dim_idx,
            cell_filter,
            return_partial,
            truncated_before_horizon,
            emit_horizon: temporal,
            physical,
        })
    }

    /// Gather the tiles an aggregate must reduce over, plus the below-horizon
    /// flag, via the cell-ceiling resolver `scan_tiles_at`.
    ///
    /// Live reads (no `AS OF`) resolve at the open horizon `i64::MAX`, so each
    /// cell contributes exactly once at its latest version — identical to the
    /// slice path's `Current` handling. Scanning *raw* tile versions here would
    /// double-count any cell overwritten across segments in a bitemporal array
    /// (e.g. v1 in one sealed segment, v2 in another). `system_as_of`/
    /// `valid_at_ms` narrow the cutoff for point-in-time queries; the same
    /// `shard_bucket` filter applies in all cases.
    ///
    /// A `region` prunes whole prefixes before decode. Its exact cell filter
    /// runs after the overlay merge, so staged cells outside it drop too.
    ///
    /// Returns an error *detail* string (wrapped into `ErrorCode::Internal` by
    /// the caller) rather than a `Response`, so it can borrow `&self` cleanly.
    fn collect_agg_tiles(&self, scan: AggTileScan<'_>) -> Result<(Vec<TilePayload>, bool), String> {
        let AggTileScan {
            array_id,
            schema,
            shard_bucket,
            system_as_of,
            valid_at_ms,
            overlay_txn,
            region,
        } = scan;
        let cutoff = system_as_of.unwrap_or(i64::MAX);
        let store = self
            .array_engine
            .store(array_id)
            .map_err(|e| format!("array '{}' not open: {e}", array_id.name))?;
        let (mut resolved_tiles, truncated_before_horizon) = store
            .scan_shard_tiles_at(cutoff, valid_at_ms, shard_bucket, region)
            .map_err(|e| format!("array aggregate scan: {e}"))?;
        // Staged cells join the SAME tile set the base cells reduce through,
        // ahead of the shard bucket filter, so they fold into the same partial
        // accumulator under the same surrogate filter.
        self.merge_array_overlay_tiles(
            ArrayOverlayMergeParams {
                txn_id: overlay_txn,
                array_id,
                schema,
                valid_at_ms,
            },
            &mut resolved_tiles,
        )
        .map_err(|e| format!("array aggregate overlay merge: {e}"))?;
        // One prepared region per scan: a zone's transformer is built once.
        let prepared = region.map(ArrayRegion::prepare);
        let mut tiles = Vec::with_capacity(resolved_tiles.len());
        for (hp, tile) in resolved_tiles {
            if !shard_bucket_admits(shard_bucket, hp) {
                continue;
            }
            let tile = match &prepared {
                Some(region) => filter_region_owned(schema, tile, region)
                    .map_err(|e| format!("array aggregate region filter: {e}"))?,
                None => tile,
            };
            tiles.push(TilePayload::Sparse(tile));
        }
        Ok((tiles, truncated_before_horizon))
    }

    /// Reduce the resolved tiles into a scalar or grouped aggregate and encode
    /// the response. Shared by current-state and temporal queries so the wire
    /// shape can never diverge between them.
    ///
    /// - `return_partial` (distributed shards): emits the
    ///   `(Vec<ArrayAggPartial>, truncated_before_horizon)` tuple via
    ///   `encode_bitemporal_agg_partial` — the single partial wire shape the
    ///   cluster `exec_agg` decodes.
    /// - otherwise: emits finalized `{"result"}` / `{"group","result"}` rows,
    ///   plus a trailing `{"truncated_before_horizon": bool}` summary row when
    ///   `emit_horizon` is set (temporal queries only). The cluster
    ///   `finalize_agg_partials` produces this exact same shape.
    fn reduce_and_encode_agg(&self, e: AggEmit<'_>) -> Response {
        let AggEmit {
            task,
            schema,
            all_tiles,
            attr_idx,
            reducer,
            group_by_dim_idx,
            cell_filter,
            return_partial,
            truncated_before_horizon,
            emit_horizon,
            physical,
        } = e;

        let r = match map_reducer(reducer) {
            Ok(r) => r,
            Err(code) => return self.response_error(task, code),
        };
        let attr = attr_idx as usize;
        let Some(spec) = schema.attrs.get(attr) else {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "array '{}' aggregate: attr {attr} of {} attrs",
                        schema.name,
                        schema.attrs.len()
                    ),
                },
            );
        };
        let read = AggRead {
            reducer: r,
            meta: &spec.meta,
            physical,
        };

        if group_by_dim_idx < 0 {
            let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
            let mut acc: Option<AggregateResult> = None;
            for tile in all_tiles {
                if deadline.expired() {
                    return self.response_error(task, deadline.error_code());
                }
                let sparse = match unwrap_sparse(tile) {
                    Ok(s) => s,
                    Err(code) => return self.response_error(task, code),
                };
                let sparse = match apply_surrogate_filter(schema, sparse, cell_filter) {
                    Ok(s) => s,
                    Err(code) => return self.response_error(task, code),
                };
                let part = aggregate_attr(&sparse, attr, &read);
                match acc.as_mut() {
                    Some(prev) => prev.absorb(part),
                    None => acc = Some(part),
                }
            }
            let result = acc.unwrap_or(AggregateResult::Empty(r));
            if return_partial {
                let partial = agg_result_to_partial(ArrayAggGroupKey::Scalar, result);
                return encode_bitemporal_agg_partial(
                    self,
                    task,
                    &[partial],
                    truncated_before_horizon,
                );
            }
            let mut rows = match result_rows(None, result) {
                Ok(rows) => rows,
                Err(code) => return self.response_error(task, code),
            };
            push_horizon_summary(&mut rows, emit_horizon, truncated_before_horizon);
            return encode_agg_rows(self, task, &rows);
        }

        let dim = group_by_dim_idx as usize;
        if dim >= schema.dims.len() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "array '{}' aggregate: group_by_dim {dim} of {} dims",
                        schema.name,
                        schema.dims.len()
                    ),
                },
            );
        }
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        let mut order: Vec<CoordValue> = Vec::new();
        let mut by_key: HashMap<CoordValue, AggregateResult> = HashMap::new();
        for tile in all_tiles {
            if deadline.expired() {
                return self.response_error(task, deadline.error_code());
            }
            let sparse = match unwrap_sparse(tile) {
                Ok(s) => s,
                Err(code) => return self.response_error(task, code),
            };
            let sparse = match apply_surrogate_filter(schema, sparse, cell_filter) {
                Ok(s) => s,
                Err(code) => return self.response_error(task, code),
            };
            let groups: Vec<GroupAggregate> = group_by_dim(&sparse, dim, attr, &read);
            for g in groups {
                match by_key.get_mut(&g.key) {
                    Some(prev) => prev.absorb(g.result),
                    None => {
                        order.push(g.key.clone());
                        by_key.insert(g.key, g.result);
                    }
                }
            }
        }

        if return_partial {
            let partials: Vec<ArrayAggPartial> = order
                .iter()
                .filter_map(|key| {
                    by_key
                        .remove(key)
                        .map(|agg| agg_result_to_partial(coord_to_group_key(key), agg))
                })
                .collect();
            return encode_bitemporal_agg_partial(self, task, &partials, truncated_before_horizon);
        }

        let mut rows: Vec<AggRow> = Vec::with_capacity(order.len() + 1);
        for key in order {
            let group = match coord_to_agg_cell(&key) {
                Ok(cell) => cell,
                Err(code) => return self.response_error(task, code),
            };
            let result = by_key.remove(&key).unwrap_or(AggregateResult::Empty(r));
            match result_rows(Some(group), result) {
                Ok(group_rows) => rows.extend(group_rows),
                Err(code) => return self.response_error(task, code),
            }
        }
        push_horizon_summary(&mut rows, emit_horizon, truncated_before_horizon);
        encode_agg_rows(self, task, &rows)
    }
}

/// Append the trailing `{"truncated_before_horizon": bool}` summary row when
/// `emit_horizon` is set. No-op otherwise so non-temporal aggregates keep their
/// long-standing row shape.
fn push_horizon_summary(
    rows: &mut Vec<AggRow>,
    emit_horizon: bool,
    truncated_before_horizon: bool,
) {
    if !emit_horizon {
        return;
    }
    let mut summary: BTreeMap<&'static str, AggCell> = BTreeMap::new();
    summary.insert(
        "truncated_before_horizon",
        AggCell::Bool(truncated_before_horizon),
    );
    rows.push(summary);
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
