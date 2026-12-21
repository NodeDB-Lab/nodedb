// SPDX-License-Identifier: BUSL-1.1

//! CRDT list-op WAL replay: re-executes logged block-list mutation intent
//! (`CrdtOp::ListInsert` / `ListDelete` / `ListMove`) after a crash.
//!
//! `RecordType::CrdtListOp` carries the **intent** — collection, document,
//! list path, operation kind, and position(s) — rather than a Loro delta,
//! because the Data Plane never appends to the WAL and the Control Plane has
//! no `LoroDoc` to compute a delta from. Replay re-executes the exact same
//! live handler (`execute_crdt_list_insert` / `_delete` / `_move`) that ran
//! when the write was first accepted, so replay and live semantics cannot
//! diverge. See `wal::CrdtListOpWalRecord`'s doc comment for the full
//! rationale and why this is deliberately NOT `RecordType::CrdtDelta`.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::CrdtListOpWalRecord;
use nodedb_physical::physical_plan::CrdtOp;
use nodedb_types::{RowIdentity, Surrogate};

/// Narrow a WAL-logged `u64` list position to the `usize` the live
/// `execute_crdt_list_*` handlers take. The error names the field on a
/// platform where `usize` is narrower than `u64` and the logged position
/// does not fit. It never truncates via `as`, which would silently replay at
/// the wrong position.
fn wal_list_index(field: &str, value: u64) -> crate::Result<usize> {
    usize::try_from(value).map_err(|_| crate::Error::Internal {
        detail: format!("CrdtListOp position {field} = {value} does not fit usize"),
    })
}

impl CoreLoop {
    /// Try to decode `record` as a `RecordType::CrdtListOp` record and, if it
    /// is one, replay it.
    ///
    /// Returns `None` when `record` is not a `CrdtListOp` record (caller
    /// falls through to the next replay pass), `Some(0)` when it decoded but
    /// was tombstoned, routed to another core, or the live re-execution
    /// reported a typed error (logged, never panics), `Some(1)` on
    /// successful replay.
    pub(in crate::data::executor) fn try_replay_crdt_list(
        &mut self,
        record: &nodedb_wal::WalRecord,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        use nodedb_wal::record::RecordType;

        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::CrdtListOp) {
            return None;
        }

        // Route to the correct core by vShard — same scheme every other
        // per-core replay pass uses (see `replay_crdt_wal`).
        let vshard_id = record.header.vshard_id as usize;
        let target_core = if num_cores > 0 {
            vshard_id % num_cores
        } else {
            0
        };
        if target_core != self.core_id {
            return Some(0);
        }

        let Ok(payload) = zerompk::from_msgpack::<CrdtListOpWalRecord>(&record.payload) else {
            self.replay_record_rejected(
                "crdt",
                record.header.lsn,
                None,
                "malformed CrdtListOp WAL record",
            );
            return Some(0);
        };

        let tenant_id = record.header.tenant_id;
        let record_lsn = record.header.lsn;
        let (collection, surrogate) = match &payload {
            CrdtListOpWalRecord::Insert {
                collection,
                surrogate,
                ..
            }
            | CrdtListOpWalRecord::Delete {
                collection,
                surrogate,
                ..
            }
            | CrdtListOpWalRecord::Move {
                collection,
                surrogate,
                ..
            } => (collection, Surrogate::new(*surrogate)),
        };
        if tombstones.is_tombstoned(record.header.database_id, tenant_id, collection, record_lsn) {
            return Some(0);
        }
        // Every list-op writer carries the document's bound surrogate. A
        // record without it is refused, never replayed under `ZERO`.
        if surrogate == Surrogate::ZERO {
            self.replay_record_unapplied(
                "crdt",
                "list_identity",
                record_lsn,
                &format!("CRDT list op in '{collection}' carries no surrogate"),
            );
            return Some(0);
        }

        let tid = TenantId::new(tenant_id);
        let database_id = DatabaseId::new(record.header.database_id);
        let vshard = VShardId::new(record.header.vshard_id);

        // The task carries the real intent even though today's handlers read
        // only the explicit args passed alongside it, not the plan itself —
        // mirrors `try_replay_columnar_predicate_dml`'s rationale: a
        // placeholder plan would silently degrade to a no-op the day a
        // handler starts reading it, and on a once-per-record startup path
        // the clone costs nothing worth that risk. The plan carries the
        // surrogate the record carries.
        //
        // Every position field below comes straight off the decoded enum
        // variant — no `Option<u64>` + `unwrap_or(0)` fallback. A record
        // whose position doesn't fit `usize` is refused (`Some(0)`, logged),
        // never silently replayed at position 0.
        //
        // The record's `document_id` is the CRDT document's client key and
        // becomes a `RowIdentity` here, at the decode boundary. `CrdtOp` and
        // the list handlers still take the key as text, so the identity is
        // rendered at each dispatch call.
        let (collection, document_id, list_path, response) = match payload {
            CrdtListOpWalRecord::Insert {
                collection,
                document_id,
                surrogate: _,
                list_path,
                index,
                fields,
            } => {
                let index = match wal_list_index("index", index) {
                    Ok(index) => index,
                    Err(e) => {
                        self.replay_record_rejected(
                            "crdt",
                            record_lsn,
                            Some(Box::new(crate::bridge::envelope::ErrorCode::from(e))),
                            "CrdtListOp position out of range",
                        );
                        return Some(0);
                    }
                };
                let document_id = RowIdentity::from_user_key(document_id);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::ListInsert {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    list_path: list_path.clone(),
                    index,
                    fields: fields.clone(),
                    surrogate,
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                let response = self.execute_crdt_list_insert(
                    &task,
                    crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        list_path: &list_path,
                        surrogate,
                    },
                    index,
                    &fields,
                );
                (collection, document_id, list_path, response)
            }
            CrdtListOpWalRecord::Delete {
                collection,
                document_id,
                surrogate: _,
                list_path,
                index,
            } => {
                let index = match wal_list_index("index", index) {
                    Ok(index) => index,
                    Err(e) => {
                        self.replay_record_rejected(
                            "crdt",
                            record_lsn,
                            Some(Box::new(crate::bridge::envelope::ErrorCode::from(e))),
                            "CrdtListOp position out of range",
                        );
                        return Some(0);
                    }
                };
                let document_id = RowIdentity::from_user_key(document_id);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::ListDelete {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    list_path: list_path.clone(),
                    index,
                    surrogate,
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                let response = self.execute_crdt_list_delete(
                    &task,
                    crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        list_path: &list_path,
                        surrogate,
                    },
                    index,
                );
                (collection, document_id, list_path, response)
            }
            CrdtListOpWalRecord::Move {
                collection,
                document_id,
                surrogate: _,
                list_path,
                from_index,
                to_index,
            } => {
                let (from_index, to_index) = match wal_list_index("from_index", from_index)
                    .and_then(|from| wal_list_index("to_index", to_index).map(|to| (from, to)))
                {
                    Ok(indexes) => indexes,
                    Err(e) => {
                        self.replay_record_rejected(
                            "crdt",
                            record_lsn,
                            Some(Box::new(crate::bridge::envelope::ErrorCode::from(e))),
                            "CrdtListOp position out of range",
                        );
                        return Some(0);
                    }
                };
                let document_id = RowIdentity::from_user_key(document_id);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::ListMove {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    list_path: list_path.clone(),
                    from_index,
                    to_index,
                    surrogate,
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                let response = self.execute_crdt_list_move(
                    &task,
                    crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        list_path: &list_path,
                        surrogate,
                    },
                    from_index,
                    to_index,
                );
                (collection, document_id, list_path, response)
            }
        };

        if response.status != Status::Ok {
            self.replay_record_rejected(
                "crdt",
                record_lsn,
                response.error_code,
                &format!(
                    "CRDT list op on '{collection}' / '{document_id}' at '{list_path}' failed"
                ),
            );
            return Some(0);
        }
        Some(1)
    }

    /// Replay every `RecordType::CrdtListOp` record in `records` to
    /// reconstruct block-list order/content after a crash.
    ///
    /// Called once during startup, after `open()` but before the event
    /// loop, as the last step of the per-engine replay chain (see
    /// `data::runtime`).
    pub fn replay_crdt_list_wal(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let mut replayed = 0usize;
        for record in records {
            if self.replay_halted() {
                break;
            }
            if let Some(applied) = self.try_replay_crdt_list(record, num_cores, tombstones) {
                replayed += applied;
            }
        }
        if replayed > 0 {
            tracing::info!(
                core = self.core_id,
                replayed,
                "WAL CRDT list-op replay complete"
            );
        }
    }
}

#[cfg(test)]
#[path = "crdt_list_tests.rs"]
mod tests;
