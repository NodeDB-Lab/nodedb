// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::Put` / `Delete` / `Flush` / `Compact` handlers.

use nodedb_array::types::ArrayId;
use nodedb_types::sync::wire::SyncProvenance;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::version_purge::under_floor;
use crate::data::executor::task::ExecutionTask;
use crate::engine::array::wal::{ArrayDeleteCell, ArrayPutCell};

impl CoreLoop {
    /// Apply an `ArrayOp::Put`. Every tile version it writes is placed on
    /// `placement`, the op's `vshard_id`.
    pub(in crate::data::executor) fn handle_array_put(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        placement: u32,
        cells_msgpack: &[u8],
        wal_lsn: u64,
        provenance: Option<&SyncProvenance>,
    ) -> Response {
        // Epoch fence — reject stale/zombie producers. Array's HLC dedup
        // handles cell-level idempotency; this is additive epoch protection.
        if let Some(prov) = provenance
            && !self.sync_fence(prov)
        {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: format!(
                        "array put fenced: producer_id={} epoch={}",
                        prov.producer_id, prov.epoch
                    ),
                },
            );
        }
        let mut cells: Vec<ArrayPutCell> = match zerompk::from_msgpack(cells_msgpack) {
            Ok(c) => c,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array put decode: {e}"),
                    },
                );
            }
        };
        // Every cell carries the surrogate its coordinator bound. One unbound
        // cell refuses the whole put before any cell is written.
        for cell in &cells {
            if let Some(refusal) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "array",
                    &array_id.name,
                    cell.surrogate,
                )
            {
                return self.response_error(task, refusal);
            }
        }
        // Every cell lands at this apply's system-time ordinal.
        if let Err(e) = self.stamp_array_puts(array_id, placement, &mut cells) {
            return self.response_error(task, ErrorCode::from(e));
        }
        let n = cells.len();
        if let Err(e) = self
            .array_engine
            .put_cells(array_id, placement, cells, wal_lsn)
        {
            // A refused cell keeps its SQLSTATE: 22003 for a value out of
            // range, 42804 for a value of another type than its attr.
            return self.response_error(task, ErrorCode::from(crate::Error::from(e)));
        }
        if let Err(e) = self.settle_array_write(task, array_id, wal_lsn) {
            return self.response_error(task, e);
        }
        // Advance HWM after durable write so the producer's array stream
        // frontier is tracked and reconstructable on replay.
        if let Some(prov) = provenance {
            self.sync_commit(prov);
        }
        encode_count_response(self, task, "inserted", n)
    }

    /// Apply an `ArrayOp::Delete`. Every tile version it writes is placed
    /// on `placement`, the op's `vshard_id`.
    pub(in crate::data::executor) fn handle_array_delete(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        placement: u32,
        coords_msgpack: &[u8],
        wal_lsn: u64,
        provenance: Option<&SyncProvenance>,
    ) -> Response {
        // Epoch fence — additive to HLC dedup.
        if let Some(prov) = provenance
            && !self.sync_fence(prov)
        {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: format!(
                        "array delete fenced: producer_id={} epoch={}",
                        prov.producer_id, prov.epoch
                    ),
                },
            );
        }
        let mut cells: Vec<ArrayDeleteCell> = match zerompk::from_msgpack(coords_msgpack) {
            Ok(c) => c,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array delete decode: {e}"),
                    },
                );
            }
        };
        // Report the number of cells that existed, not the number of
        // coordinates named: a delete of an absent coordinate affects nothing.
        let mut existed: usize = 0;
        for cell in &cells {
            match self.array_engine.contains_cell(array_id, &cell.coord) {
                Ok(true) => existed += 1,
                Ok(false) => {}
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array delete lookup: {e}"),
                        },
                    );
                }
            }
        }
        // Every tombstone lands at this apply's system-time ordinal.
        if let Err(e) = self.stamp_array_deletes(array_id, placement, &mut cells) {
            return self.response_error(task, ErrorCode::from(e));
        }
        if let Err(e) = self
            .array_engine
            .delete_cells(array_id, placement, cells, wal_lsn)
        {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array delete: {e}"),
                },
            );
        }
        if let Err(e) = self.settle_array_write(task, array_id, wal_lsn) {
            return self.response_error(task, e);
        }
        if let Some(prov) = provenance {
            self.sync_commit(prov);
        }
        encode_count_response(self, task, "deleted", existed)
    }

    pub(in crate::data::executor) fn handle_array_flush(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        wal_lsn: u64,
    ) -> Response {
        // The flush record is applied once the segment it asks for is written,
        // so the stamp that segment's manifest carries names it too.
        if wal_lsn > 0 {
            self.floors
                .applied_prefix
                .note_applied(crate::types::Lsn::new(wal_lsn));
        }
        if let Err(e) = self.flush_array(array_id) {
            return self.response_error(task, ErrorCode::from(e));
        }
        encode_count_response(self, task, "flushed", 1)
    }

    /// Account for a live cell write or delete that landed in the memtable.
    ///
    /// The Control Plane allocated `wal_lsn` from the central WAL writer, so
    /// it is the committed write LSN in the same space as the core watermark.
    /// It is noted as applied. The note
    /// comes before the threshold flush, so the stamp that flush publishes
    /// names this record. A write with no WAL record (`wal_lsn == 0`) notes
    /// nothing.
    ///
    /// A failed threshold flush fails the response. The cells stay in the
    /// memtable and the WAL record stays, so no write is lost; the next
    /// checkpoint flush retries and clamps its reported LSN if it fails too.
    fn settle_array_write(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        wal_lsn: u64,
    ) -> crate::Result<()> {
        if wal_lsn > 0 {
            let lsn = crate::types::Lsn::new(wal_lsn);
            let stamp = self.task_write_stamp_at(task, lsn);
            let stored =
                nodedb_types::QualifiedCollection::new(task.request.database_id, &array_id.name);
            self.note_write(
                task.request.database_id,
                task.request.tenant_id,
                stored.as_str(),
                None,
                stamp,
            )?;
            self.floors.applied_prefix.note_applied(lsn);
        }
        self.flush_array_if_full(array_id)
    }

    /// Stage and purge form the physical side of DROP.
    pub(in crate::data::executor) fn handle_array_drop(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
    ) -> Response {
        // The array's stored tiles change wholesale.
        self.forget_newest_ordinals();
        if let Err(e) = self.array_engine.stage_drop_array(array_id) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array drop stage: {e}"),
                },
            );
        }
        encode_count_response(self, task, "dropped", 1)
    }

    /// Move this core's store of `array_id` under `target`. An open store
    /// flushes first: WAL replay skips the source identity once its catalog
    /// row is gone, so every cell must already sit in a segment.
    pub(in crate::data::executor) fn handle_array_rekey(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        target: &ArrayId,
    ) -> Response {
        // The array's stored tiles change wholesale.
        self.forget_newest_ordinals();
        if self.array_engine.is_open(array_id)
            && let Err(e) = self.flush_array(array_id)
        {
            return self.response_error(task, ErrorCode::from(e));
        }
        if let Err(e) = self.array_engine.rekey_array(array_id, target) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array rekey: {e}"),
                },
            );
        }
        encode_count_response(self, task, "rekeyed", 1)
    }

    pub(in crate::data::executor) fn handle_array_drop_purge(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
    ) -> Response {
        // The array's stored tiles change wholesale.
        self.forget_newest_ordinals();
        if let Err(e) = self.array_engine.purge_drop_array(array_id) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array drop purge: {e}"),
                },
            );
        }
        encode_count_response(self, task, "purged", 1)
    }

    pub(in crate::data::executor) fn handle_array_compact(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        audit_retain_ms: Option<i64>,
    ) -> Response {
        // The array's stored tiles change wholesale.
        self.forget_newest_ordinals();
        // The audit window ends at the cutoff the log's newest purge named: the
        // merge collapses what that millisecond's last ordinal supersedes. Every
        // replica then keeps one history. With no purge seen since boot the merge
        // keeps it all. The window stays at or below the cleanup horizon, so no
        // open snapshot and no commit a replica still applies reads below it.
        let safe_horizon = under_floor(
            &self.maintenance.version_purge.mirror_floors,
            array_id.database_id.as_u64(),
            self.maintenance.version_purge.safe_horizon,
        );
        let horizon = audit_retain_ms
            .and(self.array_retention_floors.get(array_id))
            .map(|floor| nodedb_types::ms_to_ordinal_upper(*floor).min(safe_horizon));
        let merged = match self.array_engine.maybe_compact(array_id, horizon) {
            Ok(m) => m,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array compact: {e}"),
                    },
                );
            }
        };
        encode_count_response(self, task, "compacted", usize::from(merged))
    }
}

fn encode_count_response(core: &CoreLoop, task: &ExecutionTask, key: &str, n: usize) -> Response {
    match super::super::super::response_codec::encode_count(key, n) {
        Ok(bytes) => core.response_with_payload(task, bytes),
        Err(e) => core.response_error(task, ErrorCode::from(e)),
    }
}

#[cfg(test)]
#[path = "mutate_tests.rs"]
mod tests;
