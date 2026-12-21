// SPDX-License-Identifier: BUSL-1.1

//! Install a snapshot's node labels: every label version, and each node's
//! current label set.
//!
//! A data-group install replaces the labels of every node its vShards home:
//! it drops their label versions and current labels before it installs the
//! snapshot's. Labels of nodes outside the group stay. A CSR rebuild from the
//! edge store keeps no label, so every label the install keeps goes back onto
//! the rebuilt CSR.

use std::collections::HashSet;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::graph::edge_store::NodeLabelVersion;
use crate::types::{
    DatabaseId, HomedRecord, NodeLabelsEntry, RecordHomes, TenantDataSnapshot, TenantId,
};

/// Whether the labels of `node` home on one of `vshards`.
fn labels_owned_by(node: &str, vshards: &HashSet<u32>) -> bool {
    RecordHomes::of(HomedRecord::NodeLabels { node }).owned_by(vshards)
}

impl CoreLoop {
    /// Every labeled node's labels on this core. With `outside`, only the
    /// nodes no vShard of `outside` homes.
    pub(in crate::data::executor::handlers::snapshot) fn held_node_labels(
        &self,
        outside: Option<&HashSet<u32>>,
    ) -> Vec<NodeLabelsEntry> {
        let mut held = Vec::new();
        for (&(db, tid), partition) in self.csr.iter() {
            for (node, labels) in partition.labeled_nodes() {
                if outside.is_some_and(|group| labels_owned_by(node, group)) {
                    continue;
                }
                held.push((
                    db.as_u64(),
                    tid.as_u64(),
                    node.to_string(),
                    labels.into_iter().map(str::to_string).collect(),
                ));
            }
        }
        held
    }

    /// Whether the labels of `node` home on one of `group`.
    pub(in crate::data::executor::handlers::snapshot) fn labels_home_in(
        node: &str,
        group: &HashSet<u32>,
    ) -> bool {
        labels_owned_by(node, group)
    }

    /// Take the labels of `tenant_id`'s nodes `group` homes off the CSR.
    pub(in crate::data::executor::handlers::snapshot) fn drop_tenant_homed_labels(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        group: &HashSet<u32>,
    ) {
        let dropped: Vec<NodeLabelsEntry> = self
            .held_node_labels(None)
            .into_iter()
            .filter(|(db, tid, node, _)| {
                *db == database_id && *tid == tenant_id && labels_owned_by(node, group)
            })
            .collect();
        self.remove_label_entries(&dropped);
    }

    /// Drop the label versions of every node `group` homes, in every
    /// database and tenant.
    pub(super) fn purge_group_node_label_versions(
        &self,
        group: &HashSet<u32>,
    ) -> crate::Result<usize> {
        self.edge_store.purge_homed_node_labels(group)
    }

    /// Install the node labels of `snap` after the edge install.
    ///
    /// `kept` are the labels the install keeps. When the CSR was rebuilt
    /// they go back onto it. When it was not, a group install takes the
    /// labels of the group's nodes off it. Each node `snap` names then
    /// carries exactly its snapshot label set. Returns the label versions
    /// installed.
    pub(in crate::data::executor::handlers::snapshot) fn install_snapshot_node_labels(
        &mut self,
        kept: &[NodeLabelsEntry],
        csr_rebuilt: bool,
        group: Option<&HashSet<u32>>,
        snap: &TenantDataSnapshot,
    ) -> crate::Result<u64> {
        if csr_rebuilt {
            self.add_label_entries(kept)?;
        } else if let Some(group) = group {
            let replaced: Vec<NodeLabelsEntry> = self
                .held_node_labels(None)
                .into_iter()
                .filter(|(_, _, node, _)| labels_owned_by(node, group))
                .collect();
            self.remove_label_entries(&replaced);
        }
        for (db, tid, node, labels) in &snap.node_labels {
            let stale: Vec<String> = self
                .current_node_labels(*db, *tid, node)
                .into_iter()
                .filter(|label| !labels.contains(label))
                .collect();
            self.remove_label_entries(&[(*db, *tid, node.clone(), stale)]);
        }
        self.add_label_entries(&snap.node_labels)?;
        self.historical_csr.clear();

        let versions: Vec<NodeLabelVersion> = snap
            .node_label_versions
            .iter()
            .map(|(db, tid, node, ordinal, labels)| NodeLabelVersion {
                db: DatabaseId::new(*db),
                tid: TenantId::new(*tid),
                node: node.clone(),
                ordinal: *ordinal,
                labels: labels.clone(),
            })
            .collect();
        if !versions.is_empty() {
            self.edge_store.put_node_label_versions(&versions, None)?;
        }
        Ok(versions.len() as u64)
    }

    /// Set every label of `entries` on its node.
    fn add_label_entries(&mut self, entries: &[NodeLabelsEntry]) -> crate::Result<()> {
        for (db, tid, node, labels) in entries {
            let partition = self.csr_partition_mut(*db, *tid);
            for label in labels {
                match partition.add_node_label(node, label) {
                    Ok(true) => {}
                    Ok(false) => {
                        return Err(crate::Error::Storage {
                            engine: "graph".into(),
                            detail: format!(
                                "snapshot install: label '{label}' of node '{node}' needs more \
                                 distinct node labels than one partition holds"
                            ),
                        });
                    }
                    Err(e) => return Err(crate::Error::from(e)),
                }
            }
        }
        Ok(())
    }

    /// Take every label of `entries` off its node.
    fn remove_label_entries(&mut self, entries: &[NodeLabelsEntry]) {
        for (db, tid, node, labels) in entries {
            if labels.is_empty() {
                continue;
            }
            let partition = self.csr_partition_mut(*db, *tid);
            for label in labels {
                partition.remove_node_label(node, label);
            }
        }
    }
}

#[cfg(test)]
#[path = "node_labels_tests.rs"]
mod tests;
