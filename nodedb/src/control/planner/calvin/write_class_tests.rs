//! Unit tests for the newly-widened write variants in `is_write_plan`.
//!
//! Each test below corresponds to a variant that `plan_vshard`
//! (`control/cluster/calvin/scheduler/driver/core/routing.rs`) confirms is
//! `Vshards`-routable, and that `required_permission`
//! (`control/security/identity/plan_permission.rs`) confirms is
//! `Permission::Write` — the two pieces of evidence this widening rests on.

use super::*;
use nodedb_physical::physical_plan::{BatchEdge, CrdtOp, DocumentOp, GraphOp, KvOp, VectorOp};
use nodedb_types::{
    DatabaseId, PayloadIndexKind, QualifiedCollection, Surrogate, VectorQuantization,
    VectorStorageDtype,
};

// ── CrdtOp ──────────────────────────────────────────────────────────────────

#[test]
fn is_write_plan_true_for_crdt_apply() {
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "id1".to_owned(),
        delta: Vec::new(),
        peer_id: 0,
        mutation_id: 0,
        surrogate: Surrogate::new(1),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });
    assert!(is_write_plan(&plan), "CrdtOp::Apply must be a write");
}

#[test]
fn is_write_plan_true_for_crdt_set_constraints() {
    let plan = PhysicalPlan::Crdt(CrdtOp::SetConstraints {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        constraint_version: 1,
        constraints: Vec::new(),
    });
    assert!(
        is_write_plan(&plan),
        "CrdtOp::SetConstraints must be a write"
    );
}

#[test]
fn is_write_plan_true_for_crdt_drop_constraints() {
    let plan = PhysicalPlan::Crdt(CrdtOp::DropConstraints {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        constraint_version: 1,
    });
    assert!(
        is_write_plan(&plan),
        "CrdtOp::DropConstraints must be a write"
    );
}

#[test]
fn is_write_plan_true_for_crdt_restore_to_version() {
    let plan = PhysicalPlan::Crdt(CrdtOp::RestoreToVersion {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "id1".to_owned(),
        target_version_json: "{}".to_owned(),
        surrogate: Surrogate::new(1),
    });
    assert!(
        is_write_plan(&plan),
        "CrdtOp::RestoreToVersion must be a write"
    );
}

#[test]
fn is_write_plan_true_for_crdt_import_snapshot() {
    let plan = PhysicalPlan::Crdt(CrdtOp::ImportSnapshot {
        tenant_id: 1,
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        bytes: Vec::new(),
    });
    assert!(
        is_write_plan(&plan),
        "CrdtOp::ImportSnapshot must be a write"
    );
}

// ── DocumentOp ────────────────────────────────────────────────────────────

#[test]
fn is_write_plan_true_for_document_truncate() {
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert!(is_write_plan(&plan), "DocumentOp::Truncate must be a write");
}

// ── KvOp ─────────────────────────────────────────────────────────────────

#[test]
fn is_write_plan_true_for_kv_truncate() {
    let plan = PhysicalPlan::Kv(KvOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        restart_identity: false,
    });
    assert!(is_write_plan(&plan), "KvOp::Truncate must be a write");
}

#[test]
fn is_write_plan_true_for_kv_expire() {
    let plan = PhysicalPlan::Kv(KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        ttl_ms: 1000,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_write_plan(&plan), "KvOp::Expire must be a write");
}

#[test]
fn is_write_plan_true_for_kv_persist() {
    let plan = PhysicalPlan::Kv(KvOp::Persist {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_write_plan(&plan), "KvOp::Persist must be a write");
}

#[test]
fn is_write_plan_true_for_kv_field_set() {
    let plan = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        updates: vec![(
            "field".to_owned(),
            nodedb_physical::physical_plan::UpdateValue::Literal(b"v".to_vec()),
        )],
        surrogate: Surrogate::new(1),
        if_present: false,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_write_plan(&plan), "KvOp::FieldSet must be a write");
}

#[test]
fn is_write_plan_true_for_kv_incr() {
    let plan = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        delta: 1,
        ttl_ms: 0,
        ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    });
    assert!(is_write_plan(&plan), "KvOp::Incr must be a write");
}

#[test]
fn is_write_plan_true_for_kv_incr_float() {
    let plan = PhysicalPlan::Kv(KvOp::IncrFloat {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        delta: "1.5".into(),
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    });
    assert!(is_write_plan(&plan), "KvOp::IncrFloat must be a write");
}

#[test]
fn is_write_plan_true_for_kv_cas() {
    let plan = PhysicalPlan::Kv(KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        expected: b"old".to_vec(),
        new_value: b"new".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_write_plan(&plan), "KvOp::Cas must be a write");
}

#[test]
fn is_write_plan_true_for_kv_get_set() {
    let plan = PhysicalPlan::Kv(KvOp::GetSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        new_value: b"new".to_vec(),
        surrogate: Surrogate::new(1),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_write_plan(&plan), "KvOp::GetSet must be a write");
}

#[test]
fn is_write_plan_true_for_kv_transfer() {
    let plan = PhysicalPlan::Kv(KvOp::Transfer {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        source_key: b"a".to_vec(),
        dest_key: b"b".to_vec(),
        field: "balance".to_owned(),
        amount: nodedb_physical::physical_plan::TransferAmount::Float(10.0),
        debit_surrogate: Surrogate::new(1),
        credit_surrogate: Surrogate::new(2),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_write_plan(&plan), "KvOp::Transfer must be a write");
}

// ── VectorOp ─────────────────────────────────────────────────────────────

#[test]
fn is_write_plan_true_for_vector_multi_vector_delete() {
    let plan = PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field_name: "colbert".to_owned(),
        document_surrogate: Surrogate::new(2),
    });
    assert!(
        is_write_plan(&plan),
        "VectorOp::MultiVectorDelete must be a write"
    );
}

#[test]
fn is_write_plan_true_for_vector_direct_upsert() {
    let plan = PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".to_owned(),
        surrogate: Surrogate::new(3),
        pk_bytes: Vec::new(),
        vector: vec![0.5, 0.6],
        payload: vec![1, 2, 3],
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: vec![("tenant_id".to_owned(), PayloadIndexKind::Equality)],
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    assert!(
        is_write_plan(&plan),
        "VectorOp::DirectUpsert must be a write"
    );
}

// ── GraphOp ──────────────────────────────────────────────────────────────

#[test]
fn is_write_plan_true_for_graph_edge_put_batch() {
    let edge = BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: "a".to_owned(),
        label: "knows".to_owned(),
        dst_id: "b".to_owned(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    };
    let plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges: vec![edge] });
    assert!(
        is_write_plan(&plan),
        "GraphOp::EdgePutBatch must be a write"
    );
}

#[test]
fn is_write_plan_true_for_graph_edge_delete_batch() {
    let edge = BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: "a".to_owned(),
        label: "knows".to_owned(),
        dst_id: "b".to_owned(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    };
    let plan = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { edges: vec![edge] });
    assert!(
        is_write_plan(&plan),
        "GraphOp::EdgeDeleteBatch must be a write"
    );
}

#[test]
fn is_write_plan_true_for_graph_set_node_labels() {
    let plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "n1".to_owned(),
        labels: vec!["Person".to_owned()],
    });
    assert!(
        is_write_plan(&plan),
        "GraphOp::SetNodeLabels must be a write"
    );
}

#[test]
fn is_write_plan_true_for_graph_remove_node_labels() {
    let plan = PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
        node_id: "n1".to_owned(),
        labels: vec!["Person".to_owned()],
    });
    assert!(
        is_write_plan(&plan),
        "GraphOp::RemoveNodeLabels must be a write"
    );
}

// ── is_derived_side_effect ──────────────────────────────────────────────────

fn balance_delta_plan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "0000010f".to_owned(),
        surrogate: Surrogate::new(271),
        column: "balance".to_owned(),
        delta: "25".to_owned(),
        join_column: "account_id".to_owned(),
        join_value: "acc-1".to_owned(),
        declared_primary_key: None,
    })
}

fn point_insert_plan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_owned(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(11),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// A balance write is a DERIVED side effect, exactly as an implicit graph edge
/// is.
///
/// Both are appended by the Control Plane alongside a statement they do not
/// appear in, and neither can own that statement's applied response: the
/// `CommandComplete` tag is shaped from ONE deposited response, so a derived
/// participant winning the deposit hands the user's `INSERT` a count that
/// belongs to a row the statement never named.
#[test]
fn a_balance_write_is_a_derived_side_effect() {
    assert!(is_derived_side_effect(&balance_delta_plan()));
}

/// The user's own write is not, so it remains the participant that deposits.
/// Without a depositing participant, a cross-shard statement has no applied
/// response at all.
#[test]
fn the_users_own_write_is_not_a_derived_side_effect() {
    assert!(!is_derived_side_effect(&point_insert_plan()));
}

/// Derived does NOT mean "not a write": both still enter Calvin's write-key
/// set, which is what makes the pair multi-shard and commit atomically. The two
/// classifications answer different questions and must not be collapsed.
#[test]
fn a_derived_side_effect_is_still_a_calvin_write() {
    assert!(is_write_plan(&balance_delta_plan()));
    assert!(is_write_plan(&point_insert_plan()));
}
