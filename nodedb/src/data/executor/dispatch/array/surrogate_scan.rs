// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::SurrogateBitmapScan` handler.
//!
//! Reads each live cell of this core once at the scan's system-time cut,
//! applies the slice predicate, and emits one row per matching cell where
//! `id` is the cell's bound `Surrogate` formatted as 8-char zero-padded
//! lowercase hex (substrate row-key format). The cut is the scope of the
//! vector search the scan prefilters, so the candidates and the ranked rows
//! read one cut. The cluster coordinator unions the shard answers into the
//! prefilter bitmap of a vector search. A vector search that still carries
//! this scan as its `inline_prefilter_plan` reads it through
//! `collect_surrogates`.

use nodedb_array::query::region::ArrayRegion;
use nodedb_array::query::slice::{Slice, slice_sparse, tile_overlaps_slice};
use nodedb_array::types::ArrayId;
use nodedb_types::SystemTimeScope;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeParams;
use crate::data::executor::response_codec::encode_raw_document_rows;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::StorageKey;

impl CoreLoop {
    /// The surrogates of the cells inside `slice_msgpack` at the cut of
    /// `system_time`. A current read and a transaction snapshot read merge
    /// the transaction's staged cells, as `ARRAY_SLICE` does at the same
    /// scope. A historical read sees committed cells only. `AllVersions`
    /// has no single cut and is refused.
    pub(in crate::data::executor) fn dispatch_array_surrogate_bitmap_scan(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        slice_msgpack: &[u8],
        system_time: SystemTimeScope,
    ) -> Response {
        if matches!(system_time, SystemTimeScope::AllVersions) {
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "AS OF SYSTEM TIME NULL (all-versions) is not supported on an \
                             array prefilter; use AS OF SYSTEM TIME <ms>"
                        .into(),
                },
            );
        }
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
                        detail: format!("array surrogate-scan slice decode: {e}"),
                    },
                );
            }
        };

        // Each cell once at its version as of the cut: a cell deleted or
        // overwritten before the cut admits no older surrogate. The slice
        // prunes whole prefixes by footer MBR before decode.
        let cutoff = system_time.as_of_ordinal().unwrap_or(i64::MAX);
        let region = ArrayRegion::new(slice.clone(), None);
        let (schema, scanned) = match self.array_engine.store(array_id) {
            Ok(store) => (
                store.schema().clone(),
                store.scan_shard_tiles_at(cutoff, None, None, Some(&region)),
            ),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!("array '{}' not open: {e}", array_id.name),
                    },
                );
            }
        };
        let mut tiles = match scanned {
            Ok((tiles, _)) => tiles,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array surrogate-scan: {e}"),
                    },
                );
            }
        };
        // Read-your-own-writes: a current read and a transaction snapshot
        // read see the transaction's staged cells. `AsOf` and `Pinned` read
        // committed history and skip the overlay.
        if system_time.merges_txn_overlay()
            && let Err(e) = self.merge_array_overlay_tiles(
                ArrayOverlayMergeParams {
                    txn_id: task.request.txn_id,
                    array_id,
                    schema: &schema,
                    valid_at_ms: None,
                },
                &mut tiles,
            )
        {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array surrogate-scan overlay merge: {e}"),
                },
            );
        }

        let mut rows: Vec<(String, Vec<u8>)> = Vec::new();
        for (_, sparse) in tiles {
            if deadline.expired_now() {
                return self.response_error(task, deadline.error_code());
            }
            if !tile_overlaps_slice(&sparse.mbr.dim_mins, &sparse.mbr.dim_maxs, &slice) {
                continue;
            }
            let filtered = match slice_sparse(&schema, &sparse, &slice) {
                Ok(t) => t,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array surrogate-scan filter: {e}"),
                        },
                    );
                }
            };
            // A slice holds live rows only, and a stored live row always holds
            // its bound surrogate.
            for row in 0..filtered.row_count() {
                if deadline.expired() {
                    return self.response_error(task, deadline.error_code());
                }
                let sur = match filtered.live_surrogate(row) {
                    Ok(sur) => sur,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array surrogate-scan: {e}"),
                            },
                        );
                    }
                };
                let hex = StorageKey::for_surrogate(sur).to_string();
                // Empty msgpack map as the row body — the consumer
                // (`collect_surrogates`) only reads `id`.
                rows.push((hex, vec![0x80]));
            }
        }

        match encode_raw_document_rows(&rows) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("surrogate-scan encode: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "surrogate_scan_tests.rs"]
mod tests;
