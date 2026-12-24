// SPDX-License-Identifier: BUSL-1.1

//! WAL append dispatch for `PhysicalPlan::Graph(GraphOp)`, plus batched graph
//! edge writes (`EdgePutBatch`/`EdgeDeleteBatch`) from `CREATE GRAPH INDEX`.
//!
//! Each batch edge appends as its own single-edge `Put`/`Delete` record. A put
//! record carries the edge's `properties`, matching what `execute_edge_put_batch`
//! applies.
//!
//! An edge record is an [`EdgePutRedo`] or [`EdgeDeleteRedo`], the same payload
//! a transaction's redo carries. It carries both endpoint surrogates. A write
//! whose endpoint surrogate is `Surrogate::ZERO` is refused before any append.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::{BatchEdge, GraphOp};

use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalAppender;
use crate::wal::{EdgeDeleteRedo, EdgePutRedo, NodeLabelRedo};

/// Append the WAL record for a single `GraphOp`, returning the allocated LSN
/// for edge/node-label writes or `None` for traversal/algorithm/read variants.
/// Exhaustive match so a future write variant can't silently become non-durable.
pub(super) fn wal_append_graph_op(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    op: &GraphOp,
) -> crate::Result<Option<Lsn>> {
    let appended = match op {
        GraphOp::EdgePut {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            properties,
            src_surrogate,
            dst_surrogate,
            valid_from_ms,
            valid_until_ms,
        } => {
            let entry = encode_edge_put(EdgePutRedo {
                collection: collection.to_string(),
                src_id: src_id.clone(),
                label: label.clone(),
                dst_id: dst_id.clone(),
                edge_id: edge_id.clone(),
                properties: properties.clone(),
                src_surrogate: src_surrogate.as_u32(),
                dst_surrogate: dst_surrogate.as_u32(),
                system_from: None,
                applied: None,
                valid_from_ms: *valid_from_ms,
                valid_until_ms: *valid_until_ms,
            })?;
            Some(wal.append_put(tenant_id, vshard_id, database_id, &entry)?)
        }
        // Compiled write predicate is a planning-time artifact, deliberately not in the WAL entry.
        GraphOp::EdgeDelete {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            src_surrogate,
            dst_surrogate,
            rls_write_check: _,
            precondition: _,
        } => {
            let entry = encode_edge_delete(EdgeDeleteRedo {
                collection: collection.to_string(),
                src_id: src_id.clone(),
                label: label.clone(),
                dst_id: dst_id.clone(),
                edge_id: edge_id.clone(),
                src_surrogate: src_surrogate.as_u32(),
                dst_surrogate: dst_surrogate.as_u32(),
                system_from: None,
                applied: None,
            })?;
            Some(wal.append_delete(tenant_id, vshard_id, database_id, &entry)?)
        }
        GraphOp::SetNodeLabels { node_id, labels } => {
            let entry = NodeLabelRedo::live(node_id, labels).encode()?;
            Some(wal.append_graph_node_label_set(tenant_id, vshard_id, database_id, &entry)?)
        }
        GraphOp::RemoveNodeLabels { node_id, labels } => {
            let entry = NodeLabelRedo::live(node_id, labels).encode()?;
            Some(wal.append_graph_node_label_remove(tenant_id, vshard_id, database_id, &entry)?)
        }
        // Batched edge writes (`CREATE GRAPH INDEX` build/rollback). See module
        // doc for encoding and the last-LSN-as-watermark contract.
        GraphOp::EdgePutBatch { edges } => {
            wal_append_graph_edge_put_batch(wal, tenant_id, vshard_id, database_id, edges)?
        }
        GraphOp::EdgeDeleteBatch { edges } => {
            wal_append_graph_edge_delete_batch(wal, tenant_id, vshard_id, database_id, edges)?
        }
        // Reads / query ops / read-only resolve pass — no engine mutation here.
        GraphOp::ResolveEdgeDelete(_)
        | GraphOp::Hop { .. }
        | GraphOp::Neighbors { .. }
        | GraphOp::NeighborsMulti { .. }
        | GraphOp::Path { .. }
        | GraphOp::Subgraph { .. }
        | GraphOp::RagFusion { .. }
        | GraphOp::Algo { .. }
        | GraphOp::Match { .. }
        | GraphOp::MatchContinuation { .. }
        | GraphOp::MatchVarLenResume { .. }
        | GraphOp::BspSuperstep(_)
        | GraphOp::WccSuperstep(_)
        | GraphOp::TemporalNeighbors { .. }
        | GraphOp::Stats { .. }
        | GraphOp::NodePresenceRead { .. } => None,
        // A node delete's guard writes nothing. A TRUNCATE's edge share runs
        // only inside a Calvin transaction, whose resolved redo journals its
        // tombstones.
        GraphOp::NodeEdgeGuard { .. }
        | GraphOp::NodePresenceGuard { .. }
        | GraphOp::TruncateEdges { .. } => None,
    };
    Ok(appended)
}

/// Append one `Put` WAL record per edge in a batched edge insert. Returns the
/// last record's LSN as a "durable through here" watermark. Empty batch → `Ok(None)`.
pub(crate) fn wal_append_graph_edge_put_batch(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    edges: &[BatchEdge],
) -> crate::Result<Option<Lsn>> {
    let entries = edges
        .iter()
        .map(|edge| {
            encode_edge_put(EdgePutRedo {
                collection: edge.collection.to_string(),
                src_id: edge.src_id.clone(),
                label: edge.label.clone(),
                dst_id: edge.dst_id.clone(),
                edge_id: edge.edge_id.clone(),
                properties: edge.properties.clone(),
                src_surrogate: edge.src_surrogate.as_u32(),
                dst_surrogate: edge.dst_surrogate.as_u32(),
                system_from: None,
                applied: None,
                valid_from_ms: edge.valid_from_ms,
                valid_until_ms: edge.valid_until_ms,
            })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let mut last_lsn = None;
    for entry in entries {
        last_lsn = Some(wal.append_put(tenant_id, vshard_id, database_id, &entry)?);
    }
    Ok(last_lsn)
}

/// Append one `Delete` WAL record per edge in a batched edge delete (`CREATE
/// GRAPH INDEX` rollback). Same last-LSN-as-watermark contract as [`wal_append_graph_edge_put_batch`].
pub(crate) fn wal_append_graph_edge_delete_batch(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    edges: &[BatchEdge],
) -> crate::Result<Option<Lsn>> {
    let entries = edges
        .iter()
        .map(|edge| {
            encode_edge_delete(EdgeDeleteRedo {
                collection: edge.collection.to_string(),
                src_id: edge.src_id.clone(),
                label: edge.label.clone(),
                dst_id: edge.dst_id.clone(),
                edge_id: edge.edge_id.clone(),
                src_surrogate: edge.src_surrogate.as_u32(),
                dst_surrogate: edge.dst_surrogate.as_u32(),
                system_from: None,
                applied: None,
            })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let mut last_lsn = None;
    for entry in entries {
        last_lsn = Some(wal.append_delete(tenant_id, vshard_id, database_id, &entry)?);
    }
    Ok(last_lsn)
}

/// The refusal for an edge record whose endpoint surrogate is unbound.
fn unbound_edge(collection: &str, src_id: &str, label: &str, dst_id: &str) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "edge '{src_id}'-'{label}'->'{dst_id}' in '{collection}' carries an unbound \
             endpoint surrogate; every edge write carries both endpoint identities"
        ),
    }
}

/// Encode an edge put record. Refuses an unbound endpoint surrogate.
pub(super) fn encode_edge_put(record: EdgePutRedo) -> crate::Result<Vec<u8>> {
    if record.endpoints().is_none() {
        return Err(unbound_edge(
            &record.collection,
            &record.src_id,
            &record.label,
            &record.dst_id,
        ));
    }
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal edge put: {e}"),
    })
}

/// Encode an edge delete record. Refuses an unbound endpoint surrogate.
pub(super) fn encode_edge_delete(record: EdgeDeleteRedo) -> crate::Result<Vec<u8>> {
    if record.endpoints().is_none() {
        return Err(unbound_edge(
            &record.collection,
            &record.src_id,
            &record.label,
            &record.dst_id,
        ));
    }
    zerompk::to_msgpack_vec(&record).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal edge delete: {e}"),
    })
}

#[cfg(test)]
#[path = "graph_tests.rs"]
mod tests;
