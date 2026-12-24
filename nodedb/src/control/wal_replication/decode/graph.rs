// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Graph`.
//!
//! Every endpoint surrogate is rebuilt verbatim from the record; `entry.rs`
//! binds the whole plan afterwards.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{BatchEdge, EdgePrecondition, GraphOp};
use nodedb_types::RlsWriteCheck;

/// Fields of the `EdgePut` wire variant, bundled so [`edge_put`] stays under
/// the `too_many_arguments` clippy threshold.
pub(super) struct EdgePutFields<'a> {
    pub(super) collection: &'a str,
    pub(super) src_id: &'a str,
    pub(super) label: &'a str,
    pub(super) dst_id: &'a str,
    pub(super) edge_id: &'a str,
    pub(super) properties: &'a [u8],
    pub(super) src_surrogate: u32,
    pub(super) dst_surrogate: u32,
    pub(super) valid_from_ms: Option<i64>,
    pub(super) valid_until_ms: Option<i64>,
}

pub(super) fn edge_put(database_id: DatabaseId, f: EdgePutFields) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            f.collection.to_owned(),
        )?,
        src_id: f.src_id.to_owned(),
        label: f.label.to_owned(),
        dst_id: f.dst_id.to_owned(),
        edge_id: f.edge_id.to_owned(),
        properties: f.properties.to_vec(),
        src_surrogate: nodedb_types::Surrogate::new(f.src_surrogate),
        dst_surrogate: nodedb_types::Surrogate::new(f.dst_surrogate),
        valid_from_ms: f.valid_from_ms,
        valid_until_ms: f.valid_until_ms,
    }))
}

/// Fields of the `EdgeDelete` wire variant, borrowed from the entry.
pub(super) struct EdgeDeleteFields<'a> {
    pub(super) collection: &'a str,
    pub(super) src_id: &'a str,
    pub(super) label: &'a str,
    pub(super) dst_id: &'a str,
    pub(super) edge_id: &'a str,
    pub(super) src_surrogate: u32,
    pub(super) dst_surrogate: u32,
    pub(super) precondition: &'a EdgePrecondition,
}

pub(super) fn edge_delete(
    database_id: DatabaseId,
    f: EdgeDeleteFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Graph(GraphOp::EdgeDelete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            f.collection.to_owned(),
        )?,
        src_id: f.src_id.to_owned(),
        label: f.label.to_owned(),
        dst_id: f.dst_id.to_owned(),
        edge_id: f.edge_id.to_owned(),
        src_surrogate: nodedb_types::Surrogate::new(f.src_surrogate),
        dst_surrogate: nodedb_types::Surrogate::new(f.dst_surrogate),
        // No predicate here: this node is a follower applying an
        // already-committed write. The writing identity is not available on
        // this node. The leader enforces RLS before proposing the write.
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        precondition: f.precondition.clone(),
    }))
}

pub(super) fn set_node_labels(node_id: &str, labels: &[String]) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: node_id.to_owned(),
        labels: labels.to_vec(),
    })
}

pub(super) fn remove_node_labels(node_id: &str, labels: &[String]) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
        node_id: node_id.to_owned(),
        labels: labels.to_vec(),
    })
}

/// Rebuild every edge of a `ReplicatedBatchEdge` slice as a `BatchEdge`,
/// endpoint surrogates verbatim. Shared by the `EdgePutBatch` and
/// `EdgeDeleteBatch` decode arms.
fn batch_edges(
    database_id: DatabaseId,
    edges: &[super::super::types::ReplicatedBatchEdge],
) -> crate::Result<Vec<BatchEdge>> {
    edges
        .iter()
        .map(|e| {
            Ok(BatchEdge {
                collection: nodedb_types::QualifiedCollection::from_stored(
                    database_id,
                    e.collection.clone(),
                )?,
                src_id: e.src_id.clone(),
                label: e.label.clone(),
                dst_id: e.dst_id.clone(),
                edge_id: e.edge_id.clone(),
                src_surrogate: nodedb_types::Surrogate::new(e.src_surrogate),
                dst_surrogate: nodedb_types::Surrogate::new(e.dst_surrogate),
                valid_from_ms: e.valid_from_ms,
                valid_until_ms: e.valid_until_ms,
                properties: e.properties.clone(),
                precondition: e.precondition.clone(),
            })
        })
        .collect()
}

pub(super) fn edge_put_batch(
    database_id: DatabaseId,
    edges: &[super::super::types::ReplicatedBatchEdge],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: batch_edges(database_id, edges)?,
    }))
}

pub(super) fn edge_delete_batch(
    database_id: DatabaseId,
    edges: &[super::super::types::ReplicatedBatchEdge],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
        edges: batch_edges(database_id, edges)?,
    }))
}

#[cfg(test)]
#[path = "graph_tests.rs"]
mod tests;
