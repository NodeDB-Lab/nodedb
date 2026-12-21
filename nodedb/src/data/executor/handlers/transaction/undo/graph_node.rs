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
#[path = "graph_node_tests.rs"]
mod tests;
