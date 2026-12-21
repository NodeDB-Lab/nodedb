// SPDX-License-Identifier: BUSL-1.1

//! Undo of one graph edge write: a put or a delete.
//!
//! The write adds one version to the bitemporal edge store. The undo removes
//! that version, so no read at any system time sees the rolled-back write, as
//! if it never ran. It also puts the CSR back: the edge's presence and
//! weight, each endpoint surrogate the write rebound, and each node the write
//! created.

use tracing::error;

use super::UndoError;
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::graph::edge_store::{EdgeRef, EdgeVersionWrite};
use crate::types::{DatabaseId, TenantId};

/// The pre-image of one edge write.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct EdgeWriteUndo {
    pub database_id: u64,
    pub tid: u64,
    pub collection: String,
    pub src_id: String,
    pub label: String,
    pub dst_id: String,
    pub edge_id: String,
    /// The version the write added to the edge store.
    pub version: EdgeVersionWrite,
    /// The CSR state the write found.
    pub csr: EdgeCsrPrior,
}

/// The CSR state one edge write found.
#[derive(Debug, Clone, Default, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct EdgeCsrPrior {
    /// The edge's weight, `None` when the edge was not live.
    pub weight: Option<f64>,
    /// The surrogate each existing endpoint held, `0` for none.
    pub surrogates: Vec<(String, u32)>,
    /// The endpoints the CSR did not hold, in the order a write interns them.
    pub created_nodes: Vec<String>,
}

/// One edge a write targets.
pub(in crate::data::executor) struct EdgeTarget<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub src_id: &'a str,
    pub label: &'a str,
    pub dst_id: &'a str,
    pub edge_id: &'a str,
}

impl EdgeTarget<'_> {
    /// The undo of a write to this edge that added `version`.
    pub(in crate::data::executor) fn undo(
        &self,
        version: EdgeVersionWrite,
        csr: EdgeCsrPrior,
    ) -> EdgeWriteUndo {
        EdgeWriteUndo {
            database_id: self.database_id,
            tid: self.tid,
            collection: self.collection.to_string(),
            src_id: self.src_id.to_string(),
            label: self.label.to_string(),
            dst_id: self.dst_id.to_string(),
            edge_id: self.edge_id.to_string(),
            version,
            csr,
        }
    }
}

impl CoreLoop {
    /// The CSR state a write to `target` finds now.
    pub(in crate::data::executor) fn capture_edge_csr(
        &self,
        target: &EdgeTarget<'_>,
    ) -> EdgeCsrPrior {
        let partition = self.csr_partition(target.database_id, target.tid);
        let mut prior = EdgeCsrPrior {
            weight: partition.and_then(|p| {
                p.edge_weight_in_collection_with_id(
                    target.src_id,
                    target.label,
                    target.dst_id,
                    target.edge_id,
                    target.collection,
                )
            }),
            ..EdgeCsrPrior::default()
        };
        let endpoints = if target.src_id == target.dst_id {
            vec![target.src_id]
        } else {
            vec![target.src_id, target.dst_id]
        };
        for node in endpoints {
            match partition.filter(|p| p.contains_node(node)) {
                Some(p) => prior.surrogates.push((
                    node.to_string(),
                    p.node_surrogate(target.collection, node)
                        .map_or(0, |s| s.as_u32()),
                )),
                None => prior.created_nodes.push(node.to_string()),
            }
        }
        prior
    }

    /// Reverse one edge write.
    pub(in crate::data::executor) fn apply_undo_edge_write(
        &mut self,
        entry_index: usize,
        undo: EdgeWriteUndo,
    ) -> Result<(), UndoError> {
        let EdgeWriteUndo {
            database_id,
            tid,
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            version,
            csr,
        } = undo;
        let core = self.core_id;
        let fail = |action: String, cause: crate::Error| {
            let err = UndoError::failed(entry_index, action, cause);
            error!(
                core,
                entry_index,
                error = %err,
                "transaction undo: edge rollback failed; shard state unknown"
            );
            err
        };
        let edge_name = format!("{collection} {src_id}-[{label}]->{dst_id}");
        let database = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);

        self.edge_store
            .remove_edge_version(
                EdgeRef::new(database, tenant, &collection, &src_id, &label, &dst_id)
                    .with_id(&edge_id),
                &version,
            )
            .map_err(|e| fail(format!("removing the version of {edge_name}"), e))?;
        // A historical CSR at or above the removed version read it.
        self.historical_csr
            .invalidate_collection(database, tenant, &collection);

        let partition = self.csr_partition_mut(database_id, tid);
        partition
            .restore_edge_with_id_in_collection(
                &src_id,
                &label,
                &dst_id,
                &edge_id,
                &collection,
                csr.weight,
            )
            .map_err(|e| fail(format!("restoring the CSR edge {edge_name}"), e.into()))?;
        for (node, prior) in &csr.surrogates {
            partition.restore_node_surrogate(&collection, node, *prior);
        }
        for node in csr.created_nodes.iter().rev() {
            partition
                .withdraw_newest_node(node)
                .map_err(|e| fail(format!("withdrawing node '{node}'"), e.into()))?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "edge_write_tests.rs"]
mod tests;
