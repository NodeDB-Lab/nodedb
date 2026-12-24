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
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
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

/// The propose seams rebuild an edge delete from its replicated form, so the
/// form keeps the precondition of a single delete and of each batched edge.
#[test]
fn an_edge_delete_entry_keeps_its_precondition() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);
    for precondition in [
        EdgePrecondition::Unconditional,
        EdgePrecondition::Absent,
        EdgePrecondition::Holds(Vec::new()),
        EdgePrecondition::Holds(vec![0x81, 0xa1, b'w', 0x01]),
    ] {
        let single = PhysicalPlan::Graph(GraphOp::EdgeDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "graph"),
            src_id: "alice".into(),
            label: "knows".into(),
            dst_id: "bob".into(),
            edge_id: String::new(),
            src_surrogate: nodedb_types::Surrogate::new(11),
            dst_surrogate: nodedb_types::Surrogate::new(22),
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
            precondition: precondition.clone(),
        });
        let batch = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
            edges: vec![BatchEdge {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "graph"),
                src_id: "alice".into(),
                label: "knows".into(),
                dst_id: "bob".into(),
                edge_id: String::new(),
                src_surrogate: nodedb_types::Surrogate::new(11),
                dst_surrogate: nodedb_types::Surrogate::new(22),
                valid_from_ms: None,
                valid_until_ms: None,
                properties: Vec::new(),
                precondition: precondition.clone(),
            }],
        });
        for plan in [single, batch] {
            let bytes = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
                .expect("encode")
                .expect("an edge delete has a replicated form")
                .to_bytes();
            let entry = ReplicatedEntry::from_bytes(&bytes).expect("decode the entry");
            let carried = decode::sequenced_graph_write_plan(DatabaseId::DEFAULT, &entry.write)
                .expect("decode")
                .expect("an edge delete runs as a Calvin transaction");
            let kept = match carried {
                PhysicalPlan::Graph(GraphOp::EdgeDelete { precondition, .. }) => precondition,
                PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { mut edges }) => {
                    edges.remove(0).precondition
                }
                other => panic!("expected an edge delete, got {other:?}"),
            };
            assert_eq!(kept, precondition);
        }
    }
}
