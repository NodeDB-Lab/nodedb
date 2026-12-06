// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Graph`.
//!
//! Every endpoint surrogate is rebuilt verbatim from the record; `entry.rs`
//! binds the whole plan afterwards.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{BatchEdge, GraphOp};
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

#[allow(clippy::too_many_arguments)]
pub(super) fn edge_delete(
    database_id: DatabaseId,
    collection: &str,
    src_id: &str,
    label: &str,
    dst_id: &str,
    edge_id: &str,
    src_surrogate: u32,
    dst_surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Graph(GraphOp::EdgeDelete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        src_id: src_id.to_owned(),
        label: label.to_owned(),
        dst_id: dst_id.to_owned(),
        edge_id: edge_id.to_owned(),
        src_surrogate: nodedb_types::Surrogate::new(src_surrogate),
        dst_surrogate: nodedb_types::Surrogate::new(dst_surrogate),
        // No predicate here: this node is a follower applying an
        // already-committed write. The writing identity is not available on
        // this node. The leader enforces RLS before proposing the write.
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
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
mod tests {
    use super::*;
    use crate::control::wal_replication::decode;
    use crate::control::wal_replication::types::{ReplicatedEntry, ReplicatedWrite};
    use crate::types::{DatabaseId, TenantId, VShardId};
    use nodedb_types::QualifiedCollection;

    /// Decide + encode in one call, so each test names only the plan it encodes.
    fn to_replicated_entry(
        tenant_id: TenantId,
        database_id: DatabaseId,
        vshard_id: VShardId,
        plan: &PhysicalPlan,
    ) -> crate::Result<Option<ReplicatedEntry>> {
        let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(plan)?;
        crate::control::wal_replication::encode::to_replicated_entry(
            tenant_id,
            database_id,
            vshard_id,
            &write,
        )
    }

    #[test]
    fn edge_put_surrogates_roundtrip() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);

        let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "graph"),
            src_id: "alice".into(),
            label: "knows".into(),
            dst_id: "bob".into(),
            edge_id: String::new(),
            properties: vec![],
            src_surrogate: nodedb_types::Surrogate::new(11),
            dst_surrogate: nodedb_types::Surrogate::new(22),
            valid_from_ms: None,
            valid_until_ms: None,
        });
        let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .expect("EdgePut should produce a ReplicatedEntry");
        let bytes = entry.to_bytes();

        // Verify wire representation carries the raw u32 values.
        let decoded_entry = ReplicatedEntry::from_bytes(&bytes).expect("decode failed");
        match &decoded_entry.write {
            ReplicatedWrite::EdgePut {
                src_surrogate,
                dst_surrogate,
                ..
            } => {
                assert_eq!(
                    *src_surrogate, 11u32,
                    "src_surrogate must roundtrip on wire"
                );
                assert_eq!(
                    *dst_surrogate, 22u32,
                    "dst_surrogate must roundtrip on wire"
                );
            }
            other => panic!("expected EdgePut, got {other:?}"),
        }

        // Verify the decoded PhysicalPlan uses the carried (authoritative) surrogates.
        let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
            .expect("decode_replicated_entry error")
            .expect("decode_replicated_entry returned None");
        match decoded_plan {
            PhysicalPlan::Graph(GraphOp::EdgePut {
                src_surrogate,
                dst_surrogate,
                ..
            }) => {
                assert_eq!(
                    src_surrogate,
                    nodedb_types::Surrogate::new(11),
                    "src_surrogate must survive encode→decode"
                );
                assert_eq!(
                    dst_surrogate,
                    nodedb_types::Surrogate::new(22),
                    "dst_surrogate must survive encode→decode"
                );
            }
            other => panic!("expected Graph(EdgePut), got {other:?}"),
        }
    }

    /// The propose seams hand every edge write, single or batched, and every
    /// label write to its Calvin transaction as the plan it carries.
    #[test]
    fn every_edge_and_label_write_entry_yields_its_plan_for_calvin() {
        let tenant = TenantId::new(1);
        let vshard = VShardId::new(0);
        let edge = BatchEdge {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "graph"),
            src_id: "alice".into(),
            label: "knows".into(),
            dst_id: "bob".into(),
            edge_id: String::new(),
            src_surrogate: nodedb_types::Surrogate::new(11),
            dst_surrogate: nodedb_types::Surrogate::new(22),
            valid_from_ms: None,
            valid_until_ms: None,
            properties: vec![0x81, 0xa1, b'w', 0x01],
        };
        for plan in [
            PhysicalPlan::Graph(GraphOp::EdgePutBatch {
                edges: vec![edge.clone()],
            }),
            PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
                edges: vec![edge.clone()],
            }),
            PhysicalPlan::Graph(GraphOp::SetNodeLabels {
                node_id: "alice".into(),
                labels: vec!["person".into()],
            }),
            PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
                node_id: "alice".into(),
                labels: vec!["person".into()],
            }),
        ] {
            let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
                .expect("encode")
                .expect("an edge or label write has a replicated form");
            let carried = decode::sequenced_graph_write_plan(DatabaseId::DEFAULT, &entry.write)
                .expect("decode")
                .expect("an edge or label write runs as a Calvin transaction");
            assert_eq!(carried, plan);
        }
    }
}
