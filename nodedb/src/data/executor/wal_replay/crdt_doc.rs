// SPDX-License-Identifier: BUSL-1.1

//! CRDT document-op WAL replay: re-executes logged document-row mutation intent
//! (`CrdtOp::DocUpsert` / `DocDelete` / `DocTruncate`) after a crash.
//!
//! `RecordType::CrdtDocOp` carries the **intent** — collection, document,
//! surrogate, fields, and (for upsert) the partial flag — rather than a Loro
//! delta, because the Data Plane never appends to the WAL and the Control Plane
//! has no `LoroDoc` to compute a delta from. Replay re-executes the exact same
//! live handler (`execute_crdt_doc_upsert` / `_delete`) that ran when the write
//! was first accepted, so replay and live semantics cannot diverge. See
//! `wal::CrdtDocOpWalRecord`'s doc comment for the full rationale and why this
//! is deliberately NOT `RecordType::CrdtDelta`.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::CrdtDocOpWalRecord;
use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
use nodedb_types::{RowIdentity, Surrogate};

impl CoreLoop {
    /// Try to decode `record` as a `RecordType::CrdtDocOp` record and, if it is
    /// one, replay it.
    ///
    /// Returns `None` when `record` is not a `CrdtDocOp` record (caller falls
    /// through to the next replay pass), `Some(0)` when it decoded but was
    /// tombstoned, routed to another core, or the live re-execution reported a
    /// typed error (logged, never panics), `Some(1)` on successful replay.
    pub(in crate::data::executor) fn try_replay_crdt_doc(
        &mut self,
        record: &nodedb_wal::WalRecord,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        use nodedb_wal::record::RecordType;

        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::CrdtDocOp) {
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

        let Ok(payload) = zerompk::from_msgpack::<CrdtDocOpWalRecord>(&record.payload) else {
            self.replay_record_rejected(
                "crdt",
                record.header.lsn,
                None,
                "malformed CrdtDocOp WAL record",
            );
            return Some(0);
        };

        let tenant_id = record.header.tenant_id;
        let record_lsn = record.header.lsn;
        let collection = match &payload {
            CrdtDocOpWalRecord::Upsert { collection, .. }
            | CrdtDocOpWalRecord::Delete { collection, .. }
            | CrdtDocOpWalRecord::Truncate { collection, .. }
            | CrdtDocOpWalRecord::DeleteMany { collection, .. } => collection,
        };
        if tombstones.is_tombstoned(record.header.database_id, tenant_id, collection, record_lsn) {
            return Some(0);
        }

        let tid = TenantId::new(tenant_id);
        let database_id = DatabaseId::new(record.header.database_id);
        let vshard = VShardId::new(record.header.vshard_id);

        // The task carries the real intent so a handler that starts reading the
        // plan cannot silently degrade to a no-op (mirrors `try_replay_crdt_list`).
        //
        // The record's `document_id` is the CRDT document's client key and its
        // `surrogate` a raw `u32`; both become typed here, at the decode
        // boundary. `CrdtOp` and the handler params still carry the key as
        // text, so the identity is rendered at each dispatch call.
        let (collection, document_id, response) = match payload {
            CrdtDocOpWalRecord::Upsert {
                collection,
                document_id,
                surrogate,
                fields,
                partial,
                valid_time,
            } => {
                let document_id = RowIdentity::from_user_key(document_id);
                let surrogate = Surrogate::new(surrogate);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    fields: fields.clone(),
                    surrogate,
                    partial,
                    // Replay answers no client, so the verb only has to match
                    // the write shape: a partial write is an UPDATE, a full
                    // replace an INSERT.
                    verb: if partial {
                        CrdtWriteVerb::Update
                    } else {
                        CrdtWriteVerb::Insert
                    },
                    valid_time,
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // The upsert runs under the record's ordinal, so its version
                // rewrites the key its live apply wrote.
                let outer = self.apply_scope.replicated_ordinal;
                self.apply_scope.replicated_ordinal = record.system_ordinal().or(outer);
                let response = self.execute_crdt_doc_upsert(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc::CrdtDocUpsert {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        fields: &fields,
                        surrogate,
                        partial,
                        valid_time,
                        returning: None,
                        rls_filters: &[],
                        // The write's commit already judged its typeguards.
                        judge_guards: false,
                    },
                );
                self.apply_scope.replicated_ordinal = outer;
                (collection, document_id, response)
            }
            CrdtDocOpWalRecord::Delete {
                collection,
                document_id,
                surrogate,
            } => {
                let document_id = RowIdentity::from_user_key(document_id);
                let surrogate = Surrogate::new(surrogate);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    surrogate: Some(surrogate),
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never tombstones the node's edges: the WAL names
                // every tombstone its own write stamped.
                let response = self.execute_crdt_doc_delete(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc::CrdtDocDelete {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        surrogate: Some(surrogate),
                        returning: None,
                        rls_filters: &[],
                    },
                );
                (collection, document_id, response)
            }
            CrdtDocOpWalRecord::Truncate {
                collection,
                declared_primary_key,
            } => {
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocTruncate {
                    collection: qualified,
                    // Sequences restart on the Control Plane, never on replay.
                    restart_identity: false,
                    declared_primary_key: declared_primary_key.clone(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never cuts the collection's edges: the WAL names
                // every edge cut its own write stamped.
                let response = self.execute_crdt_doc_truncate(
                    &task,
                    &collection,
                    declared_primary_key.as_deref(),
                );
                // The record names every row of the collection.
                (collection, RowIdentity::from_user_key("*"), response)
            }
            CrdtDocOpWalRecord::DeleteMany {
                collection,
                targets,
            } => {
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let physical_targets: Vec<CrdtDeleteTarget> = targets
                    .into_iter()
                    .map(|(document_id, surrogate)| CrdtDeleteTarget {
                        document_id: RowIdentity::from_user_key(document_id).into_string(),
                        surrogate: Some(Surrogate::new(surrogate)),
                    })
                    .collect();
                let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                    collection: qualified,
                    targets: physical_targets.clone(),
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never tombstones node edges: the WAL names every
                // edge tombstone its own write stamped.
                let response = self.execute_crdt_doc_delete_many(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc_delete_many::CrdtDocDeleteMany {
                        collection: &collection,
                        targets: &physical_targets,
                        returning: None,
                        rls_filters: &[],
                    },
                );
                let label = format!("{} target(s)", physical_targets.len());
                (collection, RowIdentity::from_user_key(label), response)
            }
        };

        if response.status != Status::Ok {
            self.replay_record_rejected(
                "crdt",
                record_lsn,
                response.error_code,
                &format!("CRDT doc op on '{collection}' / '{document_id}' failed"),
            );
            return Some(0);
        }
        Some(1)
    }

    /// Replay every `RecordType::CrdtDocOp` record in `records` to reconstruct
    /// document-row content after a crash.
    ///
    /// Called once during startup, after `open()` but before the event loop, as
    /// part of the per-engine replay chain (see `wal_replay_all`).
    pub fn replay_crdt_doc_wal(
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
            if let Some(applied) = self.try_replay_crdt_doc(record, num_cores, tombstones) {
                replayed += applied;
            }
        }
        if replayed > 0 {
            tracing::info!(
                core = self.core_id,
                replayed,
                "WAL CRDT doc-op replay complete"
            );
        }
    }
}

#[cfg(test)]
#[path = "crdt_doc_tests.rs"]
mod tests;
