// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::Slice` handler.
//!
//! A read-only fan-out over the engine's tile scan. Slice prunes by
//! per-dim coord ranges and (optionally) projects an attribute subset.
//! `ARRAY_PROJECT` plans to a slice over the whole domain.
//!
//! Decoded slice payloads ride as zerompk bytes — matching the
//! contract documented on `ArrayOp::Slice::slice_msgpack`. Each emitted
//! row is the named map `slice_row::named_cell_row` builds.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use nodedb_array::query::physical::{physical_cells, physical_sparse};
use nodedb_array::query::project::{Projection, project_sparse};
use nodedb_array::query::region::{ArrayRegion, PolygonZone};
use nodedb_array::query::slice::{Slice, filter_sparse, slice_sparse_owned};
use nodedb_array::types::ArrayId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::array_route::shard_bucket_admits;
use nodedb_types::{ShardBucket, SurrogateBitmap, SystemTimeScope, Value};

/// Slice parameters bundled to avoid exceeding the 7-argument limit.
pub(in crate::data::executor) struct SliceParams<'a> {
    pub array_id: &'a ArrayId,
    pub slice_msgpack: &'a [u8],
    pub attr_projection: &'a [u32],
    pub limit: Option<u32>,
    pub cell_filter: Option<&'a SurrogateBitmap>,
    /// Optional shard bucket. When set, only tiles whose key routes to this
    /// bucket are included, so vShards that share one Data Plane return no
    /// duplicate rows.
    pub shard_bucket: Option<ShardBucket>,
    /// Bitemporal system-time scope.
    ///
    /// - `Current`: live read (effective cutoff `i64::MAX`).
    /// - `AsOf(ms)`: point-in-time snapshot at the last ordinal of `ms`.
    /// - `Pinned { ordinal }`: point-in-time snapshot at `ordinal`.
    /// - `AllVersions`: audit-log — every live cell-version, sorted ascending
    ///   by system-time ordinal, limit bounds total versions.
    pub system_time: SystemTimeScope,
    /// Bitemporal valid-time point. `None` = no valid-time filter.
    pub valid_at_ms: Option<i64>,
    /// zerompk-encoded [`PolygonZone`]. Empty = no zone.
    pub zone_msgpack: &'a [u8],
    /// Read attrs physically: a nodata cell as NULL, and a cell of an attr
    /// with a scale or offset as `raw * scale + offset`.
    pub physical: bool,
}

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeParams;
use crate::data::executor::task::ExecutionTask;
use crate::engine::array::store::catalog::{AllVersionsFilter, CellVersion};

use super::convert::{cell_value_to_value, coord_value_to_value, sparse_tile_to_array_cells};
use super::encode::encode_slice_rows;
use super::slice_row::named_cell_row;

impl CoreLoop {
    pub(in crate::data::executor) fn dispatch_array_slice(
        &mut self,
        task: &ExecutionTask,
        p: SliceParams<'_>,
    ) -> Response {
        let SliceParams {
            array_id,
            slice_msgpack,
            attr_projection,
            limit,
            cell_filter,
            shard_bucket,
            system_time,
            valid_at_ms,
            zone_msgpack,
            physical,
        } = p;

        if let Err(resp) = self.ensure_array_open(task, array_id) {
            return resp;
        }
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let slice: Slice = match zerompk::from_msgpack(slice_msgpack) {
            Ok(s) => s,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array slice decode: {e}"),
                    },
                );
            }
        };
        let zone: Option<PolygonZone> = if zone_msgpack.is_empty() {
            None
        } else {
            match zerompk::from_msgpack(zone_msgpack) {
                Ok(z) => Some(z),
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array slice zone decode: {e}"),
                        },
                    );
                }
            }
        };
        // The slice box and the zone prune together. The zone's transformer
        // is built once for the whole scan.
        let region = ArrayRegion::new(slice.clone(), zone);

        let schema = match self.array_engine.store(array_id) {
            Ok(store) => store.schema().clone(),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!("array '{}' not open: {e}", array_id.name),
                    },
                );
            }
        };

        let proj = if attr_projection.is_empty() {
            None
        } else {
            Some(Projection::new(
                attr_projection.iter().map(|&i| i as usize).collect(),
            ))
        };
        let cap = limit.map(|n| n as usize);

        match system_time {
            SystemTimeScope::AllVersions => {
                // Audit-log path: push predicates, bounded top-K, or scan budget
                // directly into the store visit so non-matching tiles stay unread.
                let budget_bytes = if cap.is_none() {
                    self.effective_scan_budget_bytes()
                } else {
                    0
                };
                let store = match self.array_engine.store(array_id) {
                    Ok(s) => s,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array '{}' not open: {e}", array_id.name),
                            },
                        );
                    }
                };
                if cap == Some(0) {
                    return encode_slice_rows(self, task, Vec::new(), false);
                }
                let prepared_region = region.prepare();
                let filter = AllVersionsFilter {
                    valid_at_ms,
                    region: Some(&prepared_region),
                    cell_filter,
                };
                let mut heap: BinaryHeap<AuditEntry> =
                    BinaryHeap::with_capacity(cap.map_or(0, |cap| cap.min(1024)));
                let mut unbounded: Vec<CellVersion> = Vec::new();
                let mut budget = RowBudget::new(budget_bytes);

                if let Err(err) = store.visit_shard_versions_all::<AllVersionsScanError>(
                    shard_bucket,
                    &filter,
                    |version| {
                        if deadline.expired() {
                            return Err(AllVersionsScanError::Budget(deadline.error_code()));
                        }
                        if let Some(cap) = cap {
                            let entry = AuditEntry(version);
                            if heap.len() < cap {
                                heap.push(entry);
                            } else if let Some(mut top) = heap.peek_mut()
                                && entry < *top
                            {
                                *top = entry;
                            }
                            Ok((heap.len() >= cap).then(|| heap.peek().expect("non-empty").0.2))
                        } else {
                            budget
                                .charge(cell_version_bytes(&version))
                                .map_err(AllVersionsScanError::Budget)?;
                            unbounded.push(version);
                            Ok(None)
                        }
                    },
                ) {
                    return match err {
                        AllVersionsScanError::Array(e) => self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array audit-log scan: {e}"),
                            },
                        ),
                        AllVersionsScanError::Budget(code) => self.response_error(task, code),
                    };
                }

                let versions: Vec<CellVersion> = if cap.is_some() {
                    heap.into_sorted_vec().into_iter().map(|e| e.0).collect()
                } else {
                    unbounded.sort_by(|(_, coord_a, sys_a, _), (_, coord_b, sys_b, _)| {
                        sys_a
                            .cmp(sys_b)
                            .then_with(|| cmp_coords_total(coord_a, coord_b))
                    });
                    unbounded
                };

                // Collect rows.
                let mut rows: Vec<Vec<u8>> = Vec::with_capacity(versions.len());
                for (_, coord, sys_ms, payload) in versions {
                    if deadline.expired() {
                        return self.response_error(task, deadline.error_code());
                    }
                    // Build coords from CoordValue.
                    let coords: Vec<Value> = coord.iter().map(coord_value_to_value).collect();
                    // Build attrs from payload, applying projection.
                    let all_attrs: Vec<Value> = if physical {
                        physical_cells(&schema, payload.attrs.clone())
                            .iter()
                            .map(cell_value_to_value)
                            .collect()
                    } else {
                        payload.attrs.iter().map(cell_value_to_value).collect()
                    };
                    let attrs = if let Some(p) = proj.as_ref() {
                        p.attr_indices
                            .iter()
                            .map(|&i| all_attrs.get(i).cloned().unwrap_or(Value::Null))
                            .collect()
                    } else {
                        all_attrs
                    };
                    match named_cell_row(&schema, coords, attrs, proj.as_ref(), Some(sys_ms)) {
                        Ok(row) => rows.push(row),
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!("array audit-log row: {e}"),
                                },
                            );
                        }
                    }
                }

                encode_slice_rows(self, task, rows, false)
            }

            SystemTimeScope::Current
            | SystemTimeScope::AsOf(_)
            | SystemTimeScope::Pinned { .. }
            | SystemTimeScope::TxnSnapshot { .. } => {
                let zone = region.zone.as_ref().map(PolygonZone::prepare);
                // Point-in-time / live path — the Ceiling resolver at the
                // scope's system-time ordinal. Tile versions are keyed by
                // ordinal: a pinned scope reads exactly at its ordinal.
                let cutoff = system_time.as_of_ordinal().unwrap_or(i64::MAX);
                let store = match self.array_engine.store(array_id) {
                    Ok(s) => s,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array '{}' not open: {e}", array_id.name),
                            },
                        );
                    }
                };
                // The region prunes whole prefixes by footer MBR before decode.
                let (mut resolved_tiles, truncated_before_horizon) = match store
                    .scan_shard_tiles_at(cutoff, valid_at_ms, shard_bucket, Some(&region))
                {
                    Ok(r) => r,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array bitemporal scan: {e}"),
                            },
                        );
                    }
                };
                if cap == Some(0) {
                    return encode_slice_rows(self, task, Vec::new(), truncated_before_horizon);
                }
                // Read-your-own-writes: a live read and a transaction
                // snapshot read inside a transaction see that transaction's
                // staged cells. `AsOf` is a snapshot of committed history and
                // skips the overlay.
                if system_time.merges_txn_overlay()
                    && let Err(e) = self.merge_array_overlay_tiles(
                        ArrayOverlayMergeParams {
                            txn_id: task.request.txn_id,
                            array_id,
                            schema: &schema,
                            valid_at_ms,
                        },
                        &mut resolved_tiles,
                    )
                {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array slice overlay merge: {e}"),
                        },
                    );
                }

                let mut rows: Vec<Vec<u8>> = Vec::new();
                'outer: for (hp, sparse) in resolved_tiles {
                    if deadline.expired_now() {
                        return self.response_error(task, deadline.error_code());
                    }
                    if !shard_bucket_admits(shard_bucket, hp) {
                        continue;
                    }
                    if !region.tile_may_contain(&sparse.mbr) {
                        continue;
                    }
                    let sliced = slice_sparse_owned(&schema, sparse, &slice);
                    let filtered = match (sliced, zone.as_ref()) {
                        (Ok(t), None) => Ok(t),
                        (Ok(t), Some(z)) => filter_sparse(&schema, &t, |c| z.contains(c)),
                        (Err(e), _) => Err(e),
                    };
                    let filtered = match filtered {
                        Ok(t) => t,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!("array slice filter: {e}"),
                                },
                            );
                        }
                    };
                    let filtered = if physical {
                        physical_sparse(&schema, filtered)
                    } else {
                        filtered
                    };
                    let final_tile = match proj.as_ref() {
                        Some(p) => match project_sparse(&filtered, p) {
                            Ok(t) => t,
                            Err(e) => {
                                return self.response_error(
                                    task,
                                    ErrorCode::Internal {
                                        detail: format!("array slice project: {e}"),
                                    },
                                );
                            }
                        },
                        None => filtered,
                    };
                    for (row_idx, cell) in sparse_tile_to_array_cells(&schema, &final_tile)
                        .into_iter()
                        .enumerate()
                    {
                        if deadline.expired() {
                            return self.response_error(task, deadline.error_code());
                        }
                        if let Some(f) = cell_filter {
                            // A slice holds live rows only, one per cell, and
                            // a stored live row always holds its surrogate.
                            let sur = match final_tile.live_surrogate(row_idx) {
                                Ok(sur) => sur,
                                Err(e) => {
                                    return self.response_error(
                                        task,
                                        ErrorCode::Internal {
                                            detail: format!("array slice filter: {e}"),
                                        },
                                    );
                                }
                            };
                            if !f.contains(sur) {
                                continue;
                            }
                        }
                        match named_cell_row(&schema, cell.coords, cell.attrs, proj.as_ref(), None)
                        {
                            Ok(row) => rows.push(row),
                            Err(e) => {
                                return self.response_error(
                                    task,
                                    ErrorCode::Internal {
                                        detail: format!("array slice row: {e}"),
                                    },
                                );
                            }
                        }
                        if cap.is_some_and(|cap| rows.len() >= cap) {
                            break 'outer;
                        }
                    }
                }

                encode_slice_rows(self, task, rows, truncated_before_horizon)
            }
        }
    }
}

enum AllVersionsScanError {
    Array(nodedb_array::ArrayError),
    Budget(ErrorCode),
}

impl From<nodedb_array::ArrayError> for AllVersionsScanError {
    fn from(e: nodedb_array::ArrayError) -> Self {
        Self::Array(e)
    }
}

struct AuditEntry(CellVersion);

impl PartialEq for AuditEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for AuditEntry {}

fn cmp_coords_total(a: &[CoordValue], b: &[CoordValue]) -> Ordering {
    a.iter()
        .zip(b.iter())
        .find_map(|(x, y)| {
            let ord = x.cmp_total(y);
            (ord != Ordering::Equal).then_some(ord)
        })
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

impl Ord for AuditEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .2
            .cmp(&other.0.2)
            .then_with(|| cmp_coords_total(&self.0.1, &other.0.1))
    }
}

impl PartialOrd for AuditEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn cell_version_bytes((_, coord, _, payload): &CellVersion) -> usize {
    let coord_bytes: usize = coord
        .iter()
        .map(|c| match c {
            CoordValue::Int64(_) | CoordValue::Float64(_) | CoordValue::TimestampMs(_) => 8,
            CoordValue::String(s) => s.len().max(8),
        })
        .sum();
    let attr_bytes: usize = payload
        .attrs
        .iter()
        .map(|a| match a {
            CellValue::Int64(_) | CellValue::Float64(_) => 8,
            CellValue::Int32(_) | CellValue::UInt32(_) | CellValue::Float32(_) => 4,
            CellValue::Int16(_) | CellValue::UInt16(_) => 2,
            CellValue::Int8(_) | CellValue::UInt8(_) | CellValue::Null => 1,
            CellValue::String(s) => s.len().max(8),
            CellValue::Bytes(b) => b.len().max(8),
        })
        .sum();
    28usize
        .saturating_add(coord_bytes)
        .saturating_add(attr_bytes)
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
