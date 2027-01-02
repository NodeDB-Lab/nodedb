// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::Elementwise` handler.
//!
//! Coord-aligned pairwise op between two open arrays sharing the same
//! schema hash. Each side reads its cells in the shard bucket, each cell
//! once at its newest version visible at the `AS OF` scope. A read with no
//! system-time cutoff also folds in the transaction's staged cells. Each
//! side unions into one sparse tile (schema comes from the left store). The
//! inner `elementwise` routine then handles outer-join semantics on
//! coordinates exactly.
//!
//! Each row's `attrs` holds one value: the op applied to the named attr. A
//! temporal read appends one `{"truncated_before_horizon": bool}` summary
//! row, as an aggregate does.
//!
//! Both arrays share one tile layout and routing, so the shard that owns a
//! coordinate holds that coordinate's cell on both sides.

use nodedb_array::query::elementwise::{BinaryOp, elementwise};
use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::sparse_tile::{RowKind, SparseRow, SparseTile, SparseTileBuilder};
use nodedb_array::types::ArrayId;
use nodedb_types::array_route::shard_bucket_admits;
use nodedb_types::{ShardBucket, SurrogateBitmap, Value};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeParams;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::ArrayBinaryOp;

use super::convert::sparse_tile_to_array_cells;
use super::encode::encode_value_rows;

/// Elementwise parameters bundled to stay under the argument limit.
pub(in crate::data::executor) struct ElementwiseParams<'a> {
    pub left: &'a ArrayId,
    pub right: &'a ArrayId,
    pub op: ArrayBinaryOp,
    /// Index of the attr the op reads.
    pub attr_idx: u32,
    pub cell_filter: Option<&'a SurrogateBitmap>,
    /// Only cells whose tile key routes to this bucket take part. `None`
    /// includes every cell.
    pub shard_bucket: Option<ShardBucket>,
    /// System-time ordinal cutoff for both sides. `None` = live read.
    pub system_as_of: Option<i64>,
    /// Valid-time point for both sides. `None` = no valid-time filter.
    pub valid_at_ms: Option<i64>,
    /// True for a live read and a transaction snapshot read: both sides
    /// fold the transaction's staged cells, and no horizon summary row is
    /// appended for the system cut.
    pub merge_overlay: bool,
}

/// The temporal scope one operand is read at.
#[derive(Clone, Copy)]
struct SideScan {
    shard_bucket: Option<ShardBucket>,
    system_as_of: Option<i64>,
    valid_at_ms: Option<i64>,
    merge_overlay: bool,
}

impl CoreLoop {
    pub(in crate::data::executor) fn dispatch_array_elementwise(
        &mut self,
        task: &ExecutionTask,
        p: ElementwiseParams<'_>,
    ) -> Response {
        let ElementwiseParams {
            left,
            right,
            op,
            attr_idx,
            cell_filter,
            shard_bucket,
            system_as_of,
            valid_at_ms,
            merge_overlay,
        } = p;
        let scan = SideScan {
            shard_bucket,
            system_as_of,
            valid_at_ms,
            merge_overlay,
        };
        let attr_idx = attr_idx as usize;
        if let Err(resp) = self.ensure_array_open(task, left) {
            return resp;
        }
        if let Err(resp) = self.ensure_array_open(task, right) {
            return resp;
        }
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let (schema, left_hash) = match self.array_engine.store(left) {
            Ok(s) => (s.schema().clone(), s.schema_hash()),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!("array '{}' not open: {e}", left.name),
                    },
                );
            }
        };
        let right_hash = match self.array_engine.store(right) {
            Ok(s) => s.schema_hash(),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!("array '{}' not open: {e}", right.name),
                    },
                );
            }
        };
        if left_hash != right_hash {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "elementwise schema hash mismatch: left={left_hash:#x} right={right_hash:#x}"
                    ),
                },
            );
        }

        let (left_tiles, left_truncated) = match self.elementwise_side(task, left, &schema, scan) {
            Ok(t) => t,
            Err(detail) => return self.response_error(task, ErrorCode::Internal { detail }),
        };
        let (right_tiles, right_truncated) = match self.elementwise_side(task, right, &schema, scan)
        {
            Ok(t) => t,
            Err(detail) => return self.response_error(task, ErrorCode::Internal { detail }),
        };

        let left_union = match union_tiles(&schema, left_tiles) {
            Ok(t) => t,
            Err(code) => return self.response_error(task, code),
        };
        let left_union = match filter_by_surrogates(&schema, left_union, cell_filter) {
            Ok(t) => t,
            Err(code) => return self.response_error(task, code),
        };
        let right_union = match union_tiles(&schema, right_tiles) {
            Ok(t) => t,
            Err(code) => return self.response_error(task, code),
        };
        let right_union = match filter_by_surrogates(&schema, right_union, cell_filter) {
            Ok(t) => t,
            Err(code) => return self.response_error(task, code),
        };

        let bin = map_op(op);
        let combined = match elementwise(&schema, &left_union, &right_union, bin, attr_idx) {
            Ok(t) => t,
            Err(e @ nodedb_array::ArrayError::NumericOverflow { .. }) => {
                return self.response_error(
                    task,
                    ErrorCode::NumericValueOutOfRange {
                        detail: format!("array elementwise: {e}"),
                    },
                );
            }
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array elementwise: {e}"),
                    },
                );
            }
        };

        let mut rows: Vec<Value> = Vec::with_capacity(combined.row_count() + 1);
        for mut cell in sparse_tile_to_array_cells(&schema, &combined) {
            if deadline.expired() {
                return self.response_error(task, deadline.error_code());
            }
            // `elementwise` checked `attr_idx` against the schema's attrs.
            let Some(result) = cell.attrs.get(attr_idx).cloned() else {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!(
                            "array elementwise: row has {} attrs, op attr is {attr_idx}",
                            cell.attrs.len()
                        ),
                    },
                );
            };
            cell.attrs = vec![result];
            rows.push(Value::ArrayCell(cell));
        }
        if (system_as_of.is_some() && !merge_overlay) || valid_at_ms.is_some() {
            rows.push(horizon_summary(left_truncated || right_truncated));
        }
        encode_value_rows(self, task, &rows)
    }

    /// The tiles of one operand in the scan's bucket: each cell once at its
    /// newest version visible at the scan's `AS OF` scope. Returns the
    /// tiles and whether the system-time cutoff predates the retained
    /// history.
    ///
    /// A live read and a transaction snapshot read merge the transaction's
    /// staged cells. `AS OF SYSTEM TIME` reads committed history, so it
    /// skips them.
    /// The overlay merges before the union and the surrogate filter, so
    /// `cell_filter` still applies to both sides and an outer-join
    /// fallthrough from a staged cell drops exactly as one from a base cell.
    /// The bucket filter runs after the merge, so a staged cell outside the
    /// bucket drops too.
    fn elementwise_side(
        &self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        schema: &ArraySchema,
        scan: SideScan,
    ) -> Result<(Vec<SparseTile>, bool), String> {
        let store = self
            .array_engine
            .store(array_id)
            .map_err(|e| format!("array '{}' not open: {e}", array_id.name))?;
        let cutoff = scan.system_as_of.unwrap_or(i64::MAX);
        let (mut tiles, truncated_before_horizon) = store
            .scan_shard_tiles_at(cutoff, scan.valid_at_ms, scan.shard_bucket, None)
            .map_err(|e| format!("array elementwise scan '{}': {e}", array_id.name))?;
        let overlay_txn = if scan.merge_overlay {
            task.request.txn_id
        } else {
            None
        };
        self.merge_array_overlay_tiles(
            ArrayOverlayMergeParams {
                txn_id: overlay_txn,
                array_id,
                schema,
                valid_at_ms: scan.valid_at_ms,
            },
            &mut tiles,
        )
        .map_err(|e| format!("array elementwise overlay merge '{}': {e}", array_id.name))?;
        let tiles = tiles
            .into_iter()
            .filter(|(hp, _)| shard_bucket_admits(scan.shard_bucket, *hp))
            .map(|(_, tile)| tile)
            .collect();
        Ok((tiles, truncated_before_horizon))
    }
}

/// The `{"truncated_before_horizon": bool}` row a temporal read appends.
fn horizon_summary(truncated_before_horizon: bool) -> Value {
    let mut summary = std::collections::HashMap::with_capacity(1);
    summary.insert(
        "truncated_before_horizon".to_string(),
        Value::Bool(truncated_before_horizon),
    );
    Value::Object(summary)
}

fn map_op(op: ArrayBinaryOp) -> BinaryOp {
    match op {
        ArrayBinaryOp::Add => BinaryOp::Add,
        ArrayBinaryOp::Sub => BinaryOp::Sub,
        ArrayBinaryOp::Mul => BinaryOp::Mul,
        ArrayBinaryOp::Div => BinaryOp::Div,
    }
}

/// Return a copy of `tile` containing only rows whose surrogate is present in
/// `filter`. When `filter` is `None` the original tile is returned unchanged.
fn filter_by_surrogates(
    schema: &ArraySchema,
    tile: SparseTile,
    filter: Option<&SurrogateBitmap>,
) -> Result<SparseTile, ErrorCode> {
    let f = match filter {
        None => return Ok(tile),
        Some(f) => f,
    };
    let n = tile.row_count();
    let mut live_idx = 0usize;
    let mut b = SparseTileBuilder::new(schema);
    for row in 0..n {
        let kind = tile.row_kind(row).map_err(|e| ErrorCode::Internal {
            detail: format!("array elementwise filter row_kind: {e}"),
        })?;
        if kind != RowKind::Live {
            continue;
        }
        let attr_row = live_idx;
        live_idx += 1;
        // A stored live row always holds its bound surrogate.
        let sur = tile.live_surrogate(row).map_err(|e| ErrorCode::Internal {
            detail: format!("array elementwise filter: {e}"),
        })?;
        if !f.contains(sur) {
            continue;
        }
        let coord: Vec<_> = tile
            .dim_dicts
            .iter()
            .map(|d| d.values[d.indices[row] as usize].clone())
            .collect();
        let attrs: Vec<_> = tile.attr_cols.iter().map(|c| c[attr_row].clone()).collect();
        let valid_from_ms = tile.valid_from_ms.get(row).copied().unwrap_or(0);
        let valid_until_ms = tile
            .valid_until_ms
            .get(row)
            .copied()
            .unwrap_or(nodedb_types::OPEN_UPPER);
        b.push_row(SparseRow::live(
            &coord,
            &attrs,
            sur,
            valid_from_ms,
            valid_until_ms,
        ))
        .map_err(|e| ErrorCode::Internal {
            detail: format!("array elementwise filter: {e}"),
        })?;
    }
    Ok(b.build())
}

fn union_tiles(schema: &ArraySchema, tiles: Vec<SparseTile>) -> Result<SparseTile, ErrorCode> {
    let mut b = SparseTileBuilder::new(schema);
    for sparse in tiles {
        let n = sparse.row_count();
        let mut live_idx = 0usize;
        for row in 0..n {
            let kind = sparse.row_kind(row).map_err(|e| ErrorCode::Internal {
                detail: format!("array elementwise union row_kind: {e}"),
            })?;
            if kind != RowKind::Live {
                continue;
            }
            let attr_row = live_idx;
            live_idx += 1;
            let coord: Vec<_> = sparse
                .dim_dicts
                .iter()
                .map(|d| d.values[d.indices[row] as usize].clone())
                .collect();
            let attrs: Vec<_> = sparse
                .attr_cols
                .iter()
                .map(|c| c[attr_row].clone())
                .collect();
            // A stored live row always holds its bound surrogate.
            let surrogate = sparse
                .live_surrogate(row)
                .map_err(|e| ErrorCode::Internal {
                    detail: format!("array elementwise union: {e}"),
                })?;
            let valid_from_ms = sparse.valid_from_ms.get(row).copied().unwrap_or(0);
            let valid_until_ms = sparse
                .valid_until_ms
                .get(row)
                .copied()
                .unwrap_or(nodedb_types::OPEN_UPPER);
            b.push_row(SparseRow::live(
                &coord,
                &attrs,
                surrogate,
                valid_from_ms,
                valid_until_ms,
            ))
            .map_err(|e| ErrorCode::Internal {
                detail: format!("array elementwise union: {e}"),
            })?;
        }
    }
    Ok(b.build())
}

#[cfg(test)]
#[path = "elementwise_tests.rs"]
mod tests;
