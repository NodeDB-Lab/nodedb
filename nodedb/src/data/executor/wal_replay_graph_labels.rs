// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for graph node-label mutations (`GraphNodeLabelSet` /
//! `GraphNodeLabelRemove`): standalone records and the sub-records of
//! committed `TransactionRedo` records.
//!
//! Unlike graph edges — which are durable via redb's synchronous commit at
//! apply time and rebuilt into the CSR from the `EdgeStore` at
//! `CoreLoop::open()` (`engine::graph::csr::rebuild::rebuild_sharded_from_store`,
//! called BEFORE any WAL replay runs) — the node-label bitset
//! (`CsrIndex::node_label_bits`) has no redb-backed durability at all. A WAL
//! record is its only durable backing, so it needs its own standalone replay
//! pass; graph otherwise has none (see `wal/redo/replay.rs`'s comment on why
//! edges only replay via `TransactionRedo` reconstitution).
//!
//! ## Ordering
//!
//! Because the CSR is fully rebuilt from the durable `EdgeStore` before this
//! pass runs, every node that has ever had an edge already exists in the CSR
//! by the time this function is called — no ordering dependency on an
//! earlier WAL record.
//!
//! ## Replay reproduces live, it does not narrow it
//!
//! A `GraphNodeLabelSet` record can only exist in the WAL because a live
//! `SetNodeLabels` (`data::executor::dispatch::graph`) already ran and already
//! ran `CoreLoop::set_node_labels`, which vivifies its node argument via
//! `ensure_node` — labeling a node with no edges yet is a supported, successful
//! live operation. Replay therefore runs the same `set_node_labels` /
//! `remove_node_label` unconditionally, with no `contains_node` precondition:
//! reproducing that vivification on restart is not "interning a phantom node",
//! it is recreating the state that legitimately existed before the crash.
//! `set_node_labels` is all-or-none: a set that exhausts the node-id space or
//! the distinct node-label limit applies nothing, and replay logs and skips
//! the record with the same error code the live handler answered.
//! `remove_node_label` never vivifies (it no-ops on an unknown node or unknown
//! label), so it is identical to live.
//!
//! ## One batch, one version commit
//!
//! A committed transaction's redo record carries one sub-record per staged
//! node delta, all at the record's LSN. The versions of one pass over them
//! commit in one storage transaction with the record's LSN mark: the whole
//! record, or one batch of a batched install. A crash after a batch leaves
//! the mark and part of the versions. That install's cursor survives the
//! crash, and replay versions every op of a record with a cursor again, at
//! the ordinal the op carries. A rollback lowers the mark back to what the
//! install found, so replay versions a rolled-back record that applies.

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use super::core_loop::CoreLoop;
use super::graph_label_apply::LabelOpKind;
use crate::bridge::envelope::ErrorCode;
use crate::wal::NodeLabelRedo;

/// The label op kind of `record`, `None` when it is no label record.
fn label_kind(record: &WalRecord) -> Option<LabelOpKind> {
    match RecordType::from_raw(record.logical_record_type())? {
        RecordType::GraphNodeLabelSet => Some(LabelOpKind::Set),
        RecordType::GraphNodeLabelRemove => Some(LabelOpKind::Remove),
        _ => None,
    }
}

/// Whether two records belong to one WAL record: the sub-records of one
/// redo record share its LSN, tenant and database.
fn same_record(a: &WalRecord, b: &WalRecord) -> bool {
    a.header.lsn == b.header.lsn
        && a.header.tenant_id == b.header.tenant_id
        && a.header.database_id == b.header.database_id
}

impl CoreLoop {
    /// Replay the label records of one WAL record: every op applies to the
    /// CSR, then every version the record writes commits in one storage
    /// transaction with the record's LSN mark. Returns how many ops applied.
    ///
    /// A malformed payload, or an op the live handler refuses (node-id space
    /// exhaustion, the distinct node-label limit), is logged and skipped:
    /// never a panic. A version write that fails takes back every op of the
    /// record. In a committed-redo install each op's undo goes to the
    /// install's undo log, so a failed install takes the record back whole.
    pub(crate) fn replay_label_record(&mut self, records: &[&WalRecord]) -> usize {
        let Some(first) = records.first() else {
            return 0;
        };
        let lsn = first.header.lsn;
        let tenant_id = first.header.tenant_id;
        let database_id = first.header.database_id;
        let recording = self.recording_redo_undo();
        let mut versions = Vec::new();
        let mut local_undo = Vec::new();
        let mut applied = 0usize;
        for record in records {
            let Some(kind) = label_kind(record) else {
                continue;
            };
            let Ok(op) = NodeLabelRedo::decode(&record.payload) else {
                self.replay_record_rejected(
                    "graph",
                    lsn,
                    None,
                    "malformed graph node-label WAL record",
                );
                continue;
            };
            if self.claim_for_validation() {
                continue;
            }
            match self.apply_label_op(database_id, tenant_id, &op, kind, Some(lsn)) {
                Ok(done) => {
                    if recording {
                        self.record_redo_undo([done.undo]);
                    } else {
                        local_undo.push(done.undo);
                    }
                    versions.extend(done.version);
                    applied += 1;
                }
                Err(code) => {
                    let detail = format!(
                        "{kind:?} of labels {:?} on node '{}' failed",
                        op.labels, op.node_id
                    );
                    self.replay_record_rejected("graph", lsn, Some(Box::new(code)), &detail);
                }
            }
        }
        if versions.is_empty() {
            return applied;
        }
        match self
            .edge_store
            .put_node_label_versions_marked(&versions, Some(lsn))
        {
            Ok(put) => {
                let replaced = put.replaced;
                if recording {
                    if let Some(scope) = self.redo_apply.scope.as_mut() {
                        scope.label_mark_before.get_or_insert(put.mark_before);
                    }
                    let undo: Vec<_> = versions
                        .iter()
                        .zip(replaced)
                        .map(|(version, replaced)| Self::label_version_undo(version, replaced))
                        .collect();
                    self.record_redo_undo(undo);
                }
                applied
            }
            Err(error) => {
                // An install's own rollback takes back the recorded ops.
                let code = match self.rollback_undo_log(database_id, tenant_id, local_undo) {
                    Ok(()) => ErrorCode::from(error),
                    Err(undo_error) => ErrorCode::from(undo_error),
                };
                let detail = format!(
                    "writing the {} label versions of the record failed",
                    versions.len()
                );
                self.replay_record_rejected("graph", lsn, Some(Box::new(code)), &detail);
                0
            }
        }
    }

    /// Replay every label record in `records` that routes to this core,
    /// each sub-record group of one WAL record as one
    /// [`CoreLoop::replay_label_record`]. `records` is in LSN order.
    ///
    /// A record at or below the label checkpoint's durable LSN is skipped:
    /// the restored labels hold it. A snapshot install leaves labels no WAL
    /// record carries, and its checkpoint is durable through the install, so
    /// an older record of the installed nodes never lands on top of them.
    pub(crate) fn replay_label_records(
        &mut self,
        records: &[WalRecord],
        num_cores: usize,
    ) -> usize {
        let floor = self.floors.graph_label_durable_lsn.as_u64();
        let mut replayed = 0usize;
        let mut group: Vec<&WalRecord> = Vec::new();
        for record in records {
            if self.replay_halted() {
                group.clear();
                break;
            }
            if label_kind(record).is_none() || record.header.lsn <= floor {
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
            if group
                .first()
                .is_some_and(|first| !same_record(first, record))
            {
                replayed += self.replay_label_record(&group);
                group.clear();
            }
            group.push(record);
        }
        if !group.is_empty() {
            replayed += self.replay_label_record(&group);
        }
        replayed
    }

    /// Replay every standalone `GraphNodeLabelSet` / `GraphNodeLabelRemove`
    /// record in `records`.
    ///
    /// Called once during startup, after the CSR has been rebuilt from the
    /// `EdgeStore` (in `CoreLoop::open`) and before the event loop starts.
    /// Node-label records carry no `collection` field (labels are
    /// tenant/database-scoped, not collection-scoped — see
    /// `GraphOp::SetNodeLabels`), so there is nothing to check against
    /// `CollectionTombstoned` tombstones here, unlike the other per-engine
    /// replay passes.
    pub(crate) fn replay_graph_node_label_wal(&mut self, records: &[WalRecord], num_cores: usize) {
        let replayed = self.replay_label_records(records, num_cores);
        if replayed > 0 {
            tracing::info!(
                core = self.core_id,
                replayed,
                "WAL graph node-label replay complete"
            );
        }
    }

    /// Replay the `GraphNodeLabelSet` / `GraphNodeLabelRemove` sub-records
    /// reconstituted from committed `TransactionRedo` records. The sub-records
    /// of one redo record share its LSN, so they replay as one record.
    pub(crate) fn replay_graph_node_labels_redo(
        &mut self,
        records: &[WalRecord],
        num_cores: usize,
    ) {
        let replayed = self.replay_label_records(records, num_cores);
        if replayed > 0 {
            tracing::info!(
                core = self.core_id,
                replayed,
                "WAL graph node-label redo replay complete"
            );
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_graph_labels_tests.rs"]
mod tests;
