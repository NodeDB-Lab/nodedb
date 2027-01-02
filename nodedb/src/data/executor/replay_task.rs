// SPDX-License-Identifier: BUSL-1.1

//! The synthetic `ExecutionTask` a replay arm hands a live handler.

use crate::bridge::envelope::{PhysicalPlan, Priority, Request};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::{ExecutionTask, TaskState};
use crate::types::{DatabaseId, ReadConsistency};

impl CoreLoop {
    /// Build a synthetic replay `ExecutionTask` embedding `plan`.
    ///
    /// Shared with `wal_replay_columnar_dml` — every replay handler that
    /// re-invokes a live execute_* method needs the same minimal task shape.
    pub(in crate::data::executor) fn replay_task(
        tenant_id: crate::types::TenantId,
        database_id: DatabaseId,
        vshard_id: crate::types::VShardId,
        plan: PhysicalPlan,
        wal_lsn: Option<crate::types::Lsn>,
    ) -> ExecutionTask {
        ExecutionTask {
            request: Request {
                request_id: crate::types::RequestId::new(0),
                tenant_id,
                database_id,
                vshard_id,
                // A replay orders against no client connection.
                stream: crate::bridge::envelope::RequestStream::Internal,
                plan,
                deadline: std::time::Instant::now()
                    + crate::data::executor::deadline::REPLAY_DEADLINE,
                priority: Priority::Normal,
                trace_id: crate::types::TraceId::ZERO,
                consistency: ReadConsistency::Strong,
                idempotency_key: None,
                event_source: crate::event::EventSource::User,
                user_roles: Vec::new(),
                user_id: None,
                statement_digest: None,
                txn_id: None,
                wal_lsn,
                resolved_now_ms: None,
                commit_hlc: None,
                system_ordinal: None,
                config_pins: None,
                admission: crate::bridge::envelope::Admission::Exempt(
                    crate::bridge::envelope::ExemptReason::AlreadyOrdered,
                ),
            },
            state: TaskState::Running,
            wal_lsn,
            resolved_now_ms: None,
            cancel_flag: None,
        }
    }

    /// The `QualifiedCollection` a replayed record names.
    ///
    /// A stored name that does not match `database_id` is reported as a
    /// record that cannot be applied, and the caller skips the record.
    pub(in crate::data::executor) fn replay_qualified(
        &mut self,
        engine: &str,
        record_lsn: u64,
        database_id: DatabaseId,
        stored_collection: String,
    ) -> Option<nodedb_types::QualifiedCollection> {
        match nodedb_types::QualifiedCollection::from_stored(database_id, stored_collection) {
            Ok(collection) => Some(collection),
            Err(error) => {
                self.replay_record_unapplied(
                    engine,
                    "collection key",
                    record_lsn,
                    &error.to_string(),
                );
                None
            }
        }
    }

    /// The vShard a replayed record's collection homes to.
    ///
    /// A replay record carries the stored, database-qualified collection
    /// name. It is de-qualified into the canonical `CollectionKey`, so the
    /// replay task carries the same vShard the live write did. A name that
    /// does not de-qualify is reported as a record that cannot be applied,
    /// and the caller skips the record.
    pub(in crate::data::executor) fn replay_vshard(
        &mut self,
        engine: &str,
        record_lsn: u64,
        database_id: DatabaseId,
        stored_collection: &str,
    ) -> Option<crate::types::VShardId> {
        match nodedb_types::CollectionKey::from_qualified_str(database_id, stored_collection) {
            Ok(key) => Some(key.vshard()),
            Err(error) => {
                self.replay_record_unapplied(
                    engine,
                    "collection key",
                    record_lsn,
                    &error.to_string(),
                );
                None
            }
        }
    }
}
