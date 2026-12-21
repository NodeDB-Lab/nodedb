use crate::bridge::envelope::PhysicalPlan;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_plan::VectorOp;
use nodedb_types::{PayloadIndexKind, QualifiedCollection, Surrogate};
use nodedb_types::{VectorQuantization, VectorStorageDtype};

use super::super::super::types::ReplicatedEntry;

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

// ---- Regression coverage: six `VectorOp` writes must not fall through
// `to_replicated_entry`'s `_ => return None` catch-all, or they never
// reach Raft. Each test runs the real encode/decode path end to end.

#[test]
fn vector_extended_variants_all_encode_to_some() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);
    let plans = vec![
        PhysicalPlan::Vector(VectorOp::DeleteBySurrogate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            surrogate: Some(Surrogate::new(1)),
            field_name: "emb".into(),
            provenance: None,
        }),
        PhysicalPlan::Vector(VectorOp::SparseInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            field_name: "sparse".into(),
            doc_id: "d1".into(),
            entries: vec![(1, 0.5)],
        }),
        PhysicalPlan::Vector(VectorOp::SparseDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            field_name: "sparse".into(),
            doc_id: "d1".into(),
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            field_name: "colbert".into(),
            document_surrogate: Surrogate::new(2),
            pk_bytes: None,
            vectors: vec![0.1, 0.2, 0.3, 0.4],
            count: 2,
            dim: 2,
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            field_name: "colbert".into(),
            document_surrogate: Surrogate::new(2),
        }),
        PhysicalPlan::Vector(VectorOp::DirectUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
            field: "emb".into(),
            surrogate: Surrogate::new(3),
            pk_bytes: Vec::new(),
            vector: vec![0.5, 0.6],
            payload: vec![1, 2, 3],
            quantization: VectorQuantization::RaBitQ,
            storage_dtype: VectorStorageDtype::F16,
            payload_indexes: vec![("tenant_id".into(), PayloadIndexKind::Equality)],
            returning: None,
            rls_filters: Vec::new(),
            on_conflict_updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        }),
    ];
    for plan in &plans {
        // Must not be `None` for any of the six.
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, plan)
                .expect("encode must not error")
                .is_some(),
            "expected {plan:?} to be replicated, but to_replicated_entry returned None \
             (this Vector write would execute locally and never reach Raft)"
        );
    }
}

fn predicate_delete(check: nodedb_types::RlsWriteCheck) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        targets: nodedb_physical::physical_plan::VectorWriteTargets::Predicate(Vec::new()),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: check,
    })
}

/// A vector-primary predicate write carrying a live policy never reaches
/// the wire: the write-resolve pass turns it into the resolved form first.
#[test]
fn a_governed_predicate_delete_is_refused_and_its_resolved_form_replicates() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);
    let live = predicate_delete(nodedb_types::RlsWriteCheck::from_injected(vec![1, 2, 3]));
    assert!(to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &live).is_err());

    let resolved = PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        mutations: vec![
            nodedb_physical::physical_plan::VectorResolvedMutation::Delete {
                surrogate: Surrogate::new(4),
                old_payload: vec![0x80],
            },
        ],
        response_payload: vec![0x81],
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &resolved)
        .expect("encode must not error")
        .expect("the resolved form must replicate");
    let (_, _, decoded, _) =
        crate::control::wal_replication::decode_replicated_entry(&entry.to_bytes())
            .expect("decode")
            .expect("a replicated entry");
    let PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
        mutations,
        response_payload,
        rls_write_check,
        ..
    }) = decoded
    else {
        panic!("decoded to the wrong shape");
    };
    assert_eq!(mutations.len(), 1);
    assert_eq!(response_payload, vec![0x81]);
    assert!(!rls_write_check.has_predicate());
}

/// A row predicate never reaches the wire, even with no write policy:
/// replay would evaluate it again. A delete naming rows replicates them.
#[test]
fn an_ungoverned_predicate_delete_is_refused_and_named_rows_replicate() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);
    let by_predicate = predicate_delete(nodedb_types::RlsWriteCheck::NoPolicyApplies);
    assert!(to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &by_predicate).is_err());

    let by_rows = PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        targets: nodedb_physical::physical_plan::VectorWriteTargets::Surrogates(vec![
            Surrogate::new(4),
        ]),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &by_rows)
        .expect("encode must not error")
        .expect("a delete naming rows must replicate");
    let (_, _, decoded, _) =
        crate::control::wal_replication::decode_replicated_entry(&entry.to_bytes())
            .expect("decode")
            .expect("a replicated entry");
    let PhysicalPlan::Vector(VectorOp::DirectDelete { targets, .. }) = decoded else {
        panic!("decoded to the wrong shape");
    };
    assert_eq!(
        targets,
        nodedb_physical::physical_plan::VectorWriteTargets::Surrogates(vec![Surrogate::new(4)])
    );
}

/// A vector-primary truncate replicates with its `restart_identity`
/// flag, so every applying node resets the same sequences.
#[test]
fn direct_truncate_round_trips_with_restart_identity() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);
    let plan = PhysicalPlan::Vector(VectorOp::DirectTruncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        restart_identity: true,
    });
    let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
        .expect("encode must not error")
        .expect("a truncate must replicate");
    let (_, _, decoded, _) =
        crate::control::wal_replication::decode_replicated_entry(&entry.to_bytes())
            .expect("decode")
            .expect("a replicated entry");
    let PhysicalPlan::Vector(VectorOp::DirectTruncate {
        collection,
        field,
        restart_identity,
    }) = decoded
    else {
        panic!("decoded to the wrong shape");
    };
    assert_eq!(collection.as_str(), "vecs");
    assert_eq!(field, "emb");
    assert!(restart_identity);
}
