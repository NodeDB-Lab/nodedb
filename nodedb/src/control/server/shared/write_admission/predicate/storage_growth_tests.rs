use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "c")
}

fn put() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: collection(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn delete() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Delete {
        collection: collection(),
        keys: vec![b"k".to_vec()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn truncate() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Truncate {
        collection: collection(),
        restart_identity: false,
    })
}

fn resolved(mutations: Vec<KvResolvedMutation>) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::ResolvedWrite {
        mutations,
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    })
}

fn resolved_delete() -> KvResolvedMutation {
    KvResolvedMutation::Delete {
        collection: collection(),
        key: b"k".to_vec(),
        precondition: None,
        expected_expire_at_ms: None,
    }
}

fn resolved_put() -> KvResolvedMutation {
    KvResolvedMutation::Put {
        collection: collection(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        expire_at_ms: 0,
        surrogate: Surrogate::new(1),
        precondition: None,
        expected_expire_at_ms: None,
    }
}

#[test]
fn an_insert_adds_storage() {
    assert!(plan_adds_storage(&put()));
}

#[test]
fn a_delete_and_a_truncate_add_no_storage() {
    assert!(!plan_adds_storage(&delete()));
    assert!(!plan_adds_storage(&truncate()));
    assert!(!plan_adds_storage(&PhysicalPlan::Meta(
        MetaOp::PurgeTenant {
            tenant_id: 1,
            collections: Vec::new(),
            vshards: Vec::new(),
        }
    )));
}

#[test]
fn a_read_adds_no_storage() {
    let plan = PhysicalPlan::Meta(MetaOp::Cancel {
        target_request_id: crate::types::RequestId::new(1),
    });
    assert!(!plan_adds_storage(&plan));
}

#[test]
fn a_resolved_write_adds_storage_when_any_mutation_adds() {
    assert!(!plan_adds_storage(&resolved(vec![resolved_delete()])));
    assert!(plan_adds_storage(&resolved(vec![
        resolved_delete(),
        resolved_put()
    ])));
}

#[test]
fn a_transaction_adds_storage_when_any_plan_adds() {
    let batch = |plans| {
        PhysicalPlan::Meta(MetaOp::ResolveTxnPart {
            txn_id: nodedb_types::id::TxnId::new(1),
            plans,
            part: 0,
            max_part_bytes: 1024,
        })
    };
    assert!(!plan_adds_storage(&batch(vec![delete(), truncate()])));
    assert!(plan_adds_storage(&batch(vec![delete(), put()])));
}

#[test]
fn an_internal_redo_install_adds_no_storage() {
    let plan = PhysicalPlan::Meta(MetaOp::CalvinDrop {
        epoch: 1,
        position: 0,
    });
    assert!(!plan_adds_storage(&plan));
}
