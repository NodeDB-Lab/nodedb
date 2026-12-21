use super::*;
use nodedb_physical::physical_plan::{CrdtOp, DocumentOp, KvOp};
use nodedb_types::{QualifiedCollection, Surrogate};

/// Decide + encode in one call, so each test names only the plan it encodes.
/// Shadows this file's `to_replicated_entry`, which takes a decided
/// [`ReplicableWrite`].
fn to_replicated_entry(
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: &PhysicalPlan,
) -> crate::Result<Option<ReplicatedEntry>> {
    let write = ReplicableWrite::decide_for_replication(plan)?;
    super::to_replicated_entry(tenant_id, database_id, vshard_id, &write)
}

#[test]
fn to_replicated_entry_writes_only() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        document_id: "d".into(),
        value: vec![],
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });
    assert!(
        to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .is_some()
    );

    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });
    assert!(
        to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
            .expect("encode must not error")
            .is_none()
    );
}

// ---- Pinned non-replicated shapes: `to_replicated_entry` returns `None`
// on purpose. An unresolved `INSERT ... SELECT` / MERGE / `UPDATE ... FROM`
// is intercepted by its orchestrator, which proposes the resolved shape
// instead;
// `Crdt::RestoreToVersion` has no `ReplicatedWrite` shape yet. Each
// assertion is a tripwire — wiring one must fail loudly and update this list.

#[test]
fn known_write_gaps_are_not_replicated() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    let staging = || {
        nodedb_physical::physical_plan::RowSource::whole_collection(QualifiedCollection::new(
            DatabaseId::DEFAULT,
            "staging",
        ))
    };
    let gaps: Vec<(&str, PhysicalPlan)> = vec![
        (
            "Document::InsertSelect (unresolved)",
            PhysicalPlan::Document(DocumentOp::InsertSelect {
                target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                source: staging(),
                returning: None,
                rls_filters: Vec::new(),
            }),
        ),
        (
            "Document::Merge (unresolved)",
            PhysicalPlan::Document(DocumentOp::Merge {
                target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                source: staging(),
                source_alias: "s".into(),
                target_join_col: "id".into(),
                source_join_col: "id".into(),
                clauses: Vec::new(),
                returning: None,
                resolved_inserts: None,
                resolved_insert_identities: Vec::new(),
                source_rows: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: Vec::new(),
                declared_primary_key: None,
                target_system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "Document::UpdateFromJoin (unresolved)",
            PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
                target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                source: staging(),
                source_alias: "s".into(),
                target_join_col: "id".into(),
                source_join_col: "id".into(),
                updates: Vec::new(),
                target_filters: Vec::new(),
                returning: None,
                source_rows: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: Vec::new(),
                declared_primary_key: None,
                target_system_time: nodedb_types::SystemTimeScope::Current,
            }),
        ),
        (
            "Crdt::RestoreToVersion",
            PhysicalPlan::Crdt(CrdtOp::RestoreToVersion {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                document_id: "id1".into(),
                target_version_json: "{}".into(),
                surrogate: Surrogate::new(1),
            }),
        ),
    ];

    for (name, plan) in &gaps {
        assert!(
            to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, plan)
                .expect("encode must not error")
                .is_none(),
            "{name} never replicates in this shape; wiring it must update this list"
        );
    }
}

/// A sync refusal is the one meta op on the Raft wire. Every replica
/// decodes the same refusal of the same frame.
#[test]
fn a_sync_refusal_replicates_and_decodes_to_itself() {
    let plan = PhysicalPlan::Meta(MetaOp::SyncRefuse {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        provenance: nodedb_types::sync::wire::SyncProvenance {
            producer_id: 4,
            epoch: 2,
            stream_id: 9,
            seq: 17,
        },
        violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("a sync refusal replicates");
    assert!(matches!(entry.write, ReplicatedWrite::SyncRefuse { .. }));

    let (_, (tenant, _, decoded, _)) =
        crate::control::wal_replication::decode::decode_parsed_entry(&entry)
            .expect("decode must not error")
            .expect("the entry carries a plan");
    assert_eq!(tenant, TenantId::new(1));
    assert_eq!(decoded, plan);
}

#[test]
fn representative_handled_writes_still_replicate() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    // Guard: a live document/KV write must still return `Some`.
    let point_put = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".into(),
        value: vec![1, 2, 3],
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });
    assert!(
        to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &point_put)
            .expect("encode must not error")
            .is_some(),
        "Document::PointPut must still replicate"
    );

    let kv_put = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        key: vec![1],
        value: vec![2],
        ttl_ms: 0,
        surrogate: Surrogate::new(7),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(
        to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &kv_put)
            .expect("encode must not error")
            .is_some(),
        "Kv::Put must still replicate"
    );
}
