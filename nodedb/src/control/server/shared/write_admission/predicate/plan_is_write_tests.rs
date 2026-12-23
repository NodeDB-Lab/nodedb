use super::*;
use nodedb_physical::physical_plan::{DocumentOp, KvOp};

#[test]
fn point_get_is_not_a_write() {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });
    assert!(!plan_is_write(&plan));
}

#[test]
fn kv_put_is_a_write() {
    let plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(plan_is_write(&plan));
}

#[test]
fn cancel_meta_op_is_not_a_write() {
    let plan = PhysicalPlan::Meta(MetaOp::Cancel {
        target_request_id: crate::types::RequestId::new(1),
    });
    assert!(!plan_is_write(&plan));
}

/// Both truncate shapes clear base state, whatever permission each needs.
#[test]
fn a_columnar_truncate_is_a_write_with_or_without_erase_history() {
    for erase_history in [false, true] {
        let plan = PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "c",
            ),
            restart_identity: false,
            system_from: None,
            erase_history,
            provenance: None,
        });
        assert!(plan_is_write(&plan), "erase_history = {erase_history}");
    }
}

/// The resolve pass needs the `Write` grant, and it writes nothing.
#[test]
fn a_columnar_resolve_pass_is_not_a_write() {
    let plan = PhysicalPlan::Columnar(ColumnarOp::ResolveDml {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        updates: Vec::new(),
        is_update: false,
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(required_permission(&plan), Permission::Write);
    assert!(!plan_is_write(&plan));
}
