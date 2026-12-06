// SPDX-License-Identifier: BUSL-1.1

//! Deleted-node-tracker undo entry application logic.
//!
//! A row delete records a deleted document's node id in the in-memory
//! `deleted_nodes` set so a subsequent `EdgePut` of the same collection to
//! that node is rejected as dangling. This tracker is IN-MEMORY, so an aborted redb write
//! transaction does NOT reverse it — a rolled-back tx DELETE must explicitly
//! un-mark the node (mirroring the vector/spatial/stats undo paths, which
//! reverse in-memory side-effects an aborted redb txn leaves behind).
//!
//! The forward capture only pushes a `MarkNodeDeleted` entry when the mark
//! newly inserted the node, so this un-mark never resurrects a tombstone a
//! prior committed op created.
//!
//! The node-label undo removes the label version the op wrote, or writes back
//! the one it replaced. It puts each label back, then withdraws the label
//! names and the node the op interned. The edge store and the CSR then hold
//! what they held before.
//!
//! Returns an [`UndoError`] on fatal failure, and the caller escalates it to
//! a typed `RollbackFailed` response.

use crate::data::executor::core_loop::CoreLoop;

use super::{UndoEntry, UndoError};

impl CoreLoop {
    pub(super) fn apply_undo_mark_node(
        &mut self,
        _entry_index: usize,
        entry: UndoEntry,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::MarkNodeDeleted {
                database_id,
                tid,
                collection,
                node_id,
            } => {
                self.unmark_node_deleted(database_id, tid, &collection, &node_id);
                Ok(())
            }
            _ => unreachable!("apply_undo_mark_node called with non-mark-node entry"),
        }
    }

    /// The undo of a node-label op on `node_id` setting or removing `labels`,
    /// captured before the op runs.
    pub(in crate::data::executor) fn capture_node_labels_undo(
        &self,
        database_id: u64,
        tid: u64,
        node_id: &str,
        labels: &[String],
    ) -> UndoEntry {
        let partition = self.csr_partition(database_id, tid);
        let local = partition.and_then(|p| p.node_id_raw(node_id));
        let prior = labels
            .iter()
            .map(|label| {
                let carried = match (partition, local) {
                    (Some(p), Some(id)) => p.node_has_label(id, label),
                    _ => false,
                };
                (label.clone(), carried)
            })
            .collect();
        let mut interned_labels: Vec<String> = Vec::new();
        for label in labels {
            let known = partition.is_some_and(|p| p.has_node_label_name(label));
            if !known && !interned_labels.contains(label) {
                interned_labels.push(label.clone());
            }
        }
        UndoEntry::NodeLabels {
            database_id,
            tid,
            node_id: node_id.to_string(),
            prior,
            interned_labels,
            created_node: local.is_none(),
            version: None,
            replaced: None,
        }
    }

    /// Put every label a node-label op touched back to its prior state, then
    /// withdraw the label names and the node the op interned.
    pub(super) fn apply_undo_node_labels(
        &mut self,
        entry_index: usize,
        undo: NodeLabelsUndo,
    ) -> Result<(), UndoError> {
        let NodeLabelsUndo {
            database_id,
            tid,
            node_id,
            prior,
            interned_labels,
            created_node,
            version,
            replaced,
        } = undo;
        if let Some(ordinal) = version {
            let db = nodedb_types::DatabaseId::new(database_id);
            let tenant = crate::types::TenantId::new(tid);
            let reverted = match &replaced {
                Some(labels) => self
                    .edge_store
                    .put_node_label_version(db, tenant, &node_id, ordinal, None, labels)
                    .map(|_| ()),
                None => self
                    .edge_store
                    .remove_node_label_version(db, tenant, &node_id, ordinal),
            };
            reverted.map_err(|e| {
                UndoError::failed(
                    entry_index,
                    format!("reverting the label version of node '{node_id}' at {ordinal}"),
                    e,
                )
            })?;
            self.historical_csr.invalidate_tenant(
                nodedb_types::DatabaseId::new(database_id),
                crate::types::TenantId::new(tid),
            );
        }
        let partition = self.csr_partition_mut(database_id, tid);
        for (label, carried) in prior {
            if carried {
                partition.add_node_label(&node_id, &label).map_err(|e| {
                    UndoError::failed(
                        entry_index,
                        format!("restoring label '{label}' on node '{node_id}'"),
                        e,
                    )
                })?;
            } else {
                partition.remove_node_label(&node_id, &label);
            }
        }
        for label in interned_labels.iter().rev() {
            partition.withdraw_newest_node_label(label).map_err(|e| {
                UndoError::failed(entry_index, format!("withdrawing label '{label}'"), e)
            })?;
        }
        if created_node {
            partition.withdraw_newest_node(&node_id).map_err(|e| {
                UndoError::failed(entry_index, format!("withdrawing node '{node_id}'"), e)
            })?;
        }
        Ok(())
    }
}

/// The fields of an `UndoEntry::NodeLabels`.
pub(super) struct NodeLabelsUndo {
    pub database_id: u64,
    pub tid: u64,
    pub node_id: String,
    pub prior: Vec<(String, bool)>,
    pub interned_labels: Vec<String>,
    pub created_node: bool,
    pub version: Option<i64>,
    pub replaced: Option<Vec<String>>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::point::apply_put::PointPutParams;
    use crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_delete_sub_record;
    use crate::engine::document::store::CollectionConfig;
    use crate::types::TenantId;
    use nodedb_types::Surrogate;

    const DB: u64 = 0;
    const TID: u64 = 1;
    const COLL: &str = "c";
    const PK: &str = "doc1";

    /// Register the collection config (secondary index on `status`) and the
    /// schemaless vector params (field `emb`), matching the parity fixture in
    /// `rollback.rs` — this file only needs it to seed a real document before
    /// exercising the node-tombstone undo path.
    fn register(core: &mut CoreLoop) {
        core.doc_configs.insert(
            (
                nodedb_types::DatabaseId::new(DB),
                TenantId::new(TID),
                COLL.to_string(),
            ),
            CollectionConfig::new(COLL).with_index("status"),
        );
        core.maintain_registered_paths_for_test();
    }

    fn doc_bytes() -> Vec<u8> {
        use nodedb_types::Value;
        let mut obj = std::collections::HashMap::new();
        obj.insert("status".to_string(), Value::String("active".into()));
        nodedb_types::value_to_msgpack(&Value::Object(obj)).unwrap()
    }

    /// Autocommit PUT via `apply_point_put` inside a self-owned redb txn (mirrors
    /// `execute_point_put`).
    fn autocommit_put(core: &mut CoreLoop) {
        let value = doc_bytes();
        let txn = core.sparse.begin_write().unwrap();
        core.apply_point_put(
            &txn,
            PointPutParams {
                resolved_targets: &[],
                database_id: DB,
                tid: TID,
                collection: COLL,
                storage_key: crate::engine::document::store::StorageKey::for_surrogate(
                    Surrogate::new(1),
                ),
                surrogate: Surrogate::new(1),
                value: &value,
                index_text: true,
                user_roles: &[],
                enforce: true,
                unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
                wal_lsn: None,
                guards: crate::data::executor::enforcement::typeguard::GuardScope::Document,
                valid_time: Default::default(),
            },
        )
        .unwrap();
        txn.commit().unwrap();
    }

    #[test]
    fn mark_node_returns_true_only_on_first_insert() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _t, _r) = make_core_with_dir(dir.path());
        assert!(
            core.mark_node_deleted(DB, TID, COLL, PK),
            "first mark newly inserts"
        );
        assert!(
            !core.mark_node_deleted(DB, TID, COLL, PK),
            "second mark is a no-op (already present)"
        );
        assert!(
            !core.is_node_deleted(DB, TID, "other", PK),
            "the mark scopes to the row's collection"
        );
        core.unmark_node_deleted(DB, TID, COLL, PK);
        assert!(!core.is_node_deleted(DB, TID, COLL, PK));
    }

    /// A tx DELETE of a document whose node a PRIOR committed op already tombstoned
    /// must NOT un-mark that node on rollback — the pre-existing tombstone survives.
    #[test]
    fn tx_delete_rollback_preserves_pre_existing_node_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _t, _r) = make_core_with_dir(dir.path());
        register(&mut core);
        autocommit_put(&mut core);

        // A prior committed op already marked this node deleted.
        assert!(core.mark_node_deleted(DB, TID, COLL, PK));
        assert!(core.is_node_deleted(DB, TID, COLL, PK));

        let undo_log =
            core.install_with_undo_for_test(TID, 20, vec![doc_delete_sub_record(COLL, PK, 1)]);
        // The delete's mark was a no-op (already marked) → no MarkNodeDeleted undo
        // was captured, so rollback must leave the tombstone intact.
        assert!(
            !undo_log
                .iter()
                .any(|e| matches!(e, UndoEntry::MarkNodeDeleted { .. })),
            "no MarkNodeDeleted undo when the node was already marked"
        );

        core.rollback_undo_log(DB, TID, undo_log)
            .expect("rollback must succeed");

        assert!(
            core.is_node_deleted(DB, TID, COLL, PK),
            "pre-existing node tombstone must survive rollback"
        );
    }

    #[test]
    fn tx_edge_put_to_deleted_node_records_no_phantom_undo() {
        use crate::bridge::envelope::Status;

        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let tenant = TenantId::new(TID);

        // The destination node is soft-deleted, so the edge insert is rejected by
        // `execute_edge_put`'s dangling-endpoint validation BEFORE any store write.
        core.mark_node_deleted(DB, TID, "c", "bob");

        let task = make_default_task();
        let mut undo_log: Vec<UndoEntry> = Vec::new();
        let resp = core.execute_edge_put_with_undo(
            &task,
            crate::data::executor::handlers::graph::EdgePutParams {
                tid: TID,
                collection: "c",
                src_id: "alice",
                label: "KNOWS",
                dst_id: "bob",
                edge_id: "",
                properties: b"p1",
                src_surrogate: nodedb_types::Surrogate::new(1),
                dst_surrogate: nodedb_types::Surrogate::new(2),
                valid_from_ms: None,
                valid_until_ms: None,
            },
            Some(&mut undo_log),
        );

        assert_eq!(
            resp.status,
            Status::Error,
            "an edge insert to a deleted node must be rejected"
        );
        assert!(
            undo_log.is_empty(),
            "a rejected insert must record no undo entry: it wrote no edge version \
             for a rollback to remove"
        );
        assert!(
            core.edge_store
                .get_edge(DB, tenant, "c", "alice", "KNOWS", "bob")
                .unwrap()
                .is_none(),
            "the rejected insert must not have written any edge version"
        );
    }
}
