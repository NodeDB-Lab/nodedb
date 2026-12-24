// SPDX-License-Identifier: BUSL-1.1

//! Encode `PhysicalPlan::Graph` variants into `ReplicatedWrite`.

use super::super::types::{ReplicatedBatchEdge, ReplicatedWrite};
use nodedb_physical::physical_plan::{BatchEdge, EdgePrecondition};

/// The fields of a `GraphOp::EdgePut`, borrowed from the plan.
pub(super) struct EdgePutEncode<'a> {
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

pub(super) fn edge_put(f: EdgePutEncode<'_>) -> ReplicatedWrite {
    ReplicatedWrite::EdgePut {
        collection: f.collection.to_owned(),
        src_id: f.src_id.to_owned(),
        label: f.label.to_owned(),
        dst_id: f.dst_id.to_owned(),
        edge_id: f.edge_id.to_owned(),
        properties: f.properties.to_vec(),
        src_surrogate: f.src_surrogate,
        dst_surrogate: f.dst_surrogate,
        valid_from_ms: f.valid_from_ms,
        valid_until_ms: f.valid_until_ms,
    }
}

/// The fields of a `GraphOp::EdgeDelete`, borrowed from the plan.
pub(super) struct EdgeDeleteEncode<'a> {
    pub(super) collection: &'a str,
    pub(super) src_id: &'a str,
    pub(super) label: &'a str,
    pub(super) dst_id: &'a str,
    pub(super) edge_id: &'a str,
    pub(super) src_surrogate: u32,
    pub(super) dst_surrogate: u32,
    pub(super) precondition: &'a EdgePrecondition,
}

pub(super) fn edge_delete(f: EdgeDeleteEncode<'_>) -> ReplicatedWrite {
    ReplicatedWrite::EdgeDelete {
        collection: f.collection.to_owned(),
        src_id: f.src_id.to_owned(),
        label: f.label.to_owned(),
        dst_id: f.dst_id.to_owned(),
        edge_id: f.edge_id.to_owned(),
        src_surrogate: f.src_surrogate,
        dst_surrogate: f.dst_surrogate,
        precondition: f.precondition.clone(),
    }
}

pub(super) fn set_node_labels(node_id: &str, labels: &[String]) -> ReplicatedWrite {
    ReplicatedWrite::SetNodeLabels {
        node_id: node_id.to_owned(),
        labels: labels.to_vec(),
    }
}

pub(super) fn remove_node_labels(node_id: &str, labels: &[String]) -> ReplicatedWrite {
    ReplicatedWrite::RemoveNodeLabels {
        node_id: node_id.to_owned(),
        labels: labels.to_vec(),
    }
}

fn to_replicated_batch_edges(edges: &[BatchEdge]) -> Vec<ReplicatedBatchEdge> {
    edges
        .iter()
        .map(|e| ReplicatedBatchEdge {
            collection: e.collection.as_str().to_owned(),
            src_id: e.src_id.clone(),
            label: e.label.clone(),
            dst_id: e.dst_id.clone(),
            edge_id: e.edge_id.clone(),
            src_surrogate: e.src_surrogate.as_u32(),
            dst_surrogate: e.dst_surrogate.as_u32(),
            valid_from_ms: e.valid_from_ms,
            valid_until_ms: e.valid_until_ms,
            properties: e.properties.clone(),
            precondition: e.precondition.clone(),
        })
        .collect()
}

pub(super) fn edge_put_batch(edges: &[BatchEdge]) -> ReplicatedWrite {
    ReplicatedWrite::EdgePutBatch {
        edges: to_replicated_batch_edges(edges),
    }
}

pub(super) fn edge_delete_batch(edges: &[BatchEdge]) -> ReplicatedWrite {
    ReplicatedWrite::EdgeDeleteBatch {
        edges: to_replicated_batch_edges(edges),
    }
}
