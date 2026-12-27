use nodedb_physical::physical_plan::{
    DocumentResolvedMutation, PhysicalPlan, ResolvedSumTarget, RowSource,
};
use nodedb_types::{RlsWriteCheck, Surrogate, SystemTimeScope};

use super::super::keys::tests::{coll, key, scope, write};
use super::super::plan::plan_footprint;
use super::*;

fn class(op: DocumentOp) -> Footprint {
    plan_footprint(&PhysicalPlan::Document(op), &scope())
}

fn put(name: &str, targets: Vec<ResolvedSumTarget>) -> DocumentOp {
    DocumentOp::PointPut {
        collection: coll(name),
        document_id: "d".into(),
        value: Vec::new(),
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: targets,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    }
}

#[test]
fn a_point_put_keys_its_collection_and_its_sum_targets() {
    assert_eq!(class(put("a", Vec::new())), write(vec![key("a")]));
    let target = ResolvedSumTarget::new("acct", "a1", Surrogate::new(7));
    assert_eq!(
        class(put("a", vec![target])),
        write(vec![key("a"), key("acct")])
    );
}

#[test]
fn a_bulk_delete_keys_its_collection() {
    let delete = DocumentOp::BulkDelete {
        collection: coll("b"),
        filters: Vec::new(),
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: SystemTimeScope::Current,
        limit: None,
    };
    assert_eq!(class(delete), write(vec![key("b")]));
}

#[test]
fn a_resolved_write_keys_every_mutated_collection() {
    let mutation = |name: &str| DocumentResolvedMutation::Delete {
        collection: coll(name),
        document_id: "d".into(),
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        precondition: None,
        precondition_valid_time: None,
        resolved_sum_targets: Vec::new(),
    };
    let op = DocumentOp::ResolvedWrite {
        mutations: vec![mutation("a"), mutation("b")],
        response_payload: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    assert_eq!(class(op), write(vec![key("a"), key("b")]));
}

#[test]
fn a_truncate_keys_its_collection() {
    let truncate = DocumentOp::Truncate {
        collection: coll("t"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    };
    assert_eq!(class(truncate), write(vec![key("t")]));
}

#[test]
fn an_insert_select_keys_its_target_alone() {
    let op = DocumentOp::InsertSelect {
        target_collection: coll("t"),
        source: RowSource::whole_collection(coll("s")),
        returning: None,
        rls_filters: Vec::new(),
    };
    assert_eq!(class(op), write(vec![key("t")]));
}

#[test]
fn a_resolve_pass_takes_the_footprint_of_its_write() {
    let op = DocumentOp::ResolveWrite(Box::new(put("a", Vec::new())));
    assert_eq!(class(op), write(vec![key("a")]));
}

#[test]
fn a_read_keys_its_collection() {
    let get = DocumentOp::PointGet {
        collection: coll("a"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    };

    assert_eq!(class(get), Footprint::Keys(vec![key("a")]));
}

/// A register writes the conflict policy and the incarnation of its
/// collection into the CRDT state every collection of the tenant shares.
#[test]
fn a_register_keys_the_crdt_state_of_its_tenant() {
    let register = DocumentOp::Register {
        collection: coll("r"),
        indexes: Vec::new(),
        crdt_enabled: false,
        storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
        enforcement: Default::default(),
        bitemporal: false,
        conflict_policy: None,
        timeseries: None,
        vector_primary: None,
        vector_fields: Vec::new(),
        declared_columns: Vec::new(),
        declared_key: None,
        text_fields: Default::default(),
        incarnation: Default::default(),
        digest: 0,
        added_columns: Vec::new(),
        pending: None,
    };
    let crdt = || crate::data::executor::core_loop::install_fence::FenceKey::CrdtTenant {
        db: crate::types::DatabaseId::DEFAULT,
        tenant: super::super::keys::tests::TENANT,
    };
    assert_eq!(class(register), write(vec![key("r"), crdt()]));
    assert_eq!(
        class(DocumentOp::RegisterBatch(Vec::new())),
        write(vec![crdt()])
    );
}
