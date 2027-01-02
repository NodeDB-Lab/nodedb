// SPDX-License-Identifier: BUSL-1.1

//! WAL replay arm for the Graph engine (edges).
//!
//! Every edge version the edge store holds has a WAL record carrying it at
//! its ordinal, and this arm applies them all in LSN order: the version
//! sub-records an autocommit edge write journals in its `WriteGroup` after
//! apply, and the sub-records of committed `TransactionRedo` records alike.
//! A restart re-applies versions the store already holds, and a
//! point-in-time restore applies the versions its base lacks.
//!
//! ## Record payload shape
//!
//! The map-encoded payloads every edge record carries:
//!
//! * PUT — [`crate::wal::EdgePutRedo`]: the edge, its properties, both endpoint
//!   surrogates, and the version's ordinal.
//! * DELETE — [`crate::wal::EdgeDeleteRedo`]: the edge, both endpoint
//!   surrogates, and the tombstone's ordinal.
//! * `GraphEdgeCut` — [`crate::wal::EdgeCutRedo`]: one TRUNCATE share's cut
//!   of an edge collection, installed by `wal_replay_redo_graph_cut`.
//!
//! A PUT or DELETE that carries an applied ordinal is a restored version: it
//! keeps its historical system time and is applied at the restore's ordinal.
//!
//! An autocommit write's pre-dispatch record carries no ordinal: the apply
//! decides it. That record is skipped here, and the version record that
//! follows it installs the version. An edge record that decodes but carries
//! an unbound endpoint surrogate is refused as unapplied. It is never
//! installed under `Surrogate::ZERO`.
//!
//! ## Idempotency
//!
//! Both ops write one version key, `(edge, ordinal)`: a PUT overwrites that
//! version and the edge's CSR entry, a DELETE writes that tombstone.
//! Re-applying either converges — no checkpoint gate. Applied through the
//! same `execute_edge_put` / `execute_edge_delete` handlers the transaction
//! batch replays through, never a reimplementation.

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use nodedb_physical::physical_plan::{EdgePrecondition, GraphOp};

use super::core_loop::CoreLoop;
use super::handlers::graph::EdgePutParams;
use super::task::{ExecutionTask, TaskState};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request};
use crate::types::{DatabaseId, Lsn, ReadConsistency};
use nodedb_types::RlsWriteCheck;

impl CoreLoop {
    /// Replay reconstituted graph edge `Put` / `Delete` redo sub-records.
    ///
    /// Only records whose payload decodes as an edge tuple are applied; KV and
    /// document `Put`/`Delete` records fail the strict decode (distinct
    /// discriminator / arity / element types) and are left to their own arms.
    pub(crate) fn replay_graph_redo(
        &mut self,
        records: &[WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let mut puts = 0usize;
        let mut deletes = 0usize;
        let mut cuts = 0usize;

        for record in records {
            if self.replay_halted() {
                break;
            }
            let record_type = RecordType::from_raw(record.logical_record_type());
            let is_put = record_type == Some(RecordType::Put);
            let is_delete = record_type == Some(RecordType::Delete);
            let is_cut = record_type == Some(RecordType::GraphEdgeCut);
            if !is_put && !is_delete && !is_cut {
                continue;
            }

            let vshard_id = record.header.vshard_id as usize;
            let target_core = if num_cores > 0 {
                vshard_id % num_cores
            } else {
                0
            };
            if target_core != self.core_id {
                continue;
            }

            let tenant_id = record.header.tenant_id;
            let database_id = DatabaseId::new(record.header.database_id);
            let record_lsn = record.header.lsn;

            if is_cut {
                if self.replay_edge_cut(record, tombstones) {
                    cuts += 1;
                }
                continue;
            }

            if is_put {
                // A payload that is not an edge put belongs to another arm.
                let Ok(edge) = zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&record.payload)
                else {
                    continue;
                };
                // An autocommit write's pre-dispatch record names the write,
                // not the version: the apply decided the ordinal, and the
                // version record journalled after apply carries it.
                if edge.system_from.is_none() {
                    continue;
                }
                let Some((src_surrogate, dst_surrogate)) = edge.endpoints() else {
                    self.replay_record_unapplied(
                        "graph",
                        "edge_put_identity",
                        record_lsn,
                        &format!(
                            "edge put in '{}' carries an unbound endpoint",
                            edge.collection
                        ),
                    );
                    continue;
                };
                let crate::wal::EdgePutRedo {
                    collection,
                    src_id,
                    label,
                    dst_id,
                    edge_id,
                    properties,
                    system_from,
                    applied,
                    valid_from_ms,
                    valid_until_ms,
                    ..
                } = edge;
                if tombstones.is_tombstoned(
                    database_id.as_u64(),
                    tenant_id,
                    &collection,
                    record_lsn,
                ) {
                    continue;
                }
                if self.claim_for_validation() {
                    continue;
                }
                let Some(qualified) =
                    self.replay_qualified("graph", record_lsn, database_id, collection.clone())
                else {
                    continue;
                };
                let task = Self::replay_graph_task(
                    tenant_id,
                    database_id,
                    crate::types::VShardId::new(record.header.vshard_id),
                    record_lsn,
                    PhysicalPlan::Graph(GraphOp::EdgePut {
                        collection: qualified,
                        src_id: src_id.clone(),
                        label: label.clone(),
                        dst_id: dst_id.clone(),
                        edge_id: edge_id.clone(),
                        properties: properties.clone(),
                        src_surrogate,
                        dst_surrogate,
                        valid_from_ms,
                        valid_until_ms,
                    }),
                );
                self.apply_scope.graph_system_from = system_from;
                self.apply_scope.graph_applied = applied;
                let mut undo = Vec::new();
                let recording = self.recording_redo_undo();
                let response = self.execute_edge_put_with_undo(
                    &task,
                    EdgePutParams {
                        tid: tenant_id,
                        collection: &collection,
                        src_id: &src_id,
                        label: &label,
                        dst_id: &dst_id,
                        edge_id: &edge_id,
                        properties: &properties,
                        src_surrogate,
                        dst_surrogate,
                        valid_from_ms,
                        valid_until_ms,
                    },
                    recording.then_some(&mut undo),
                );
                self.apply_scope.graph_system_from = None;
                self.apply_scope.graph_applied = None;
                self.record_redo_undo(undo);
                if response.status == crate::bridge::envelope::Status::Ok {
                    puts += 1;
                } else {
                    self.replay_record_rejected(
                        "graph",
                        record_lsn,
                        response.error_code,
                        &format!("graph edge put into '{collection}' failed"),
                    );
                }
            } else {
                // A payload that is not an edge delete belongs to another arm.
                let Ok(edge) = zerompk::from_msgpack::<crate::wal::EdgeDeleteRedo>(&record.payload)
                else {
                    continue;
                };
                // See the put arm: the tombstone record journalled after
                // apply carries the ordinal.
                if edge.system_from.is_none() {
                    continue;
                }
                let Some((src_surrogate, dst_surrogate)) = edge.endpoints() else {
                    self.replay_record_unapplied(
                        "graph",
                        "edge_delete_identity",
                        record_lsn,
                        &format!(
                            "edge delete in '{}' carries an unbound endpoint",
                            edge.collection
                        ),
                    );
                    continue;
                };
                let crate::wal::EdgeDeleteRedo {
                    collection,
                    src_id,
                    label,
                    dst_id,
                    edge_id,
                    system_from,
                    applied,
                    ..
                } = edge;
                if tombstones.is_tombstoned(
                    database_id.as_u64(),
                    tenant_id,
                    &collection,
                    record_lsn,
                ) {
                    continue;
                }
                if self.claim_for_validation() {
                    continue;
                }
                let Some(qualified) =
                    self.replay_qualified("graph", record_lsn, database_id, collection.clone())
                else {
                    continue;
                };
                let task = Self::replay_graph_task(
                    tenant_id,
                    database_id,
                    crate::types::VShardId::new(record.header.vshard_id),
                    record_lsn,
                    PhysicalPlan::Graph(GraphOp::EdgeDelete {
                        collection: qualified,
                        src_id: src_id.clone(),
                        label: label.clone(),
                        dst_id: dst_id.clone(),
                        edge_id: edge_id.clone(),
                        src_surrogate,
                        dst_surrogate,
                        // No predicate here: this is crash-recovery replay of
                        // an already-committed WAL record. The identity that
                        // wrote it is not present at boot.
                        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                        precondition: EdgePrecondition::Unconditional,
                    }),
                );
                self.apply_scope.graph_system_from = system_from;
                self.apply_scope.graph_applied = applied;
                let mut undo = Vec::new();
                let recording = self.recording_redo_undo();
                let response = self.execute_edge_delete_with_undo(
                    &task,
                    crate::data::executor::handlers::graph::EdgeDeleteParams {
                        tid: tenant_id,
                        collection: &collection,
                        src_id: &src_id,
                        label: &label,
                        dst_id: &dst_id,
                        edge_id: &edge_id,
                        src_surrogate,
                        dst_surrogate,
                        // Replay carries no predicate: the policy decided this
                        // edge when the record was written, and the writing
                        // identity is not present at boot.
                        rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
                        precondition: &EdgePrecondition::Unconditional,
                    },
                    recording.then_some(&mut undo),
                );
                self.apply_scope.graph_system_from = None;
                self.apply_scope.graph_applied = None;
                self.record_redo_undo(undo);
                if response.status == crate::bridge::envelope::Status::Ok {
                    deletes += 1;
                } else {
                    self.replay_record_rejected(
                        "graph",
                        record_lsn,
                        response.error_code,
                        &format!("graph edge delete in '{collection}' failed"),
                    );
                }
            }
        }

        if puts > 0 || deletes > 0 || cuts > 0 {
            tracing::info!(
                core = self.core_id,
                puts,
                deletes,
                cuts,
                "WAL graph redo replay complete"
            );
        }
    }

    /// Build a synthetic `ExecutionTask` for graph edge redo replay. Carries the
    /// enclosing record's `database_id` (which the edge handlers read for
    /// keying) and its LSN as `wal_lsn` so the write note and the
    /// newest-ordinal cache take the edge exactly as on the live path.
    fn replay_graph_task(
        tenant_id: u64,
        database_id: DatabaseId,
        vshard_id: crate::types::VShardId,
        record_lsn: u64,
        plan: PhysicalPlan,
    ) -> ExecutionTask {
        let wal_lsn = Some(Lsn::new(record_lsn));
        ExecutionTask {
            request: Request {
                request_id: crate::types::RequestId::new(0),
                tenant_id: crate::types::TenantId::new(tenant_id),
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
}

#[cfg(test)]
#[path = "wal_replay_redo_graph_tests.rs"]
mod tests;
