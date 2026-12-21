use nodedb_physical::physical_plan::KvOp;

use super::super::plan::test_support::{
    apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

/// A key-value get is narrowed to the readable subtree.
#[test]
fn get_receives_the_subtree_filter() {
    let cache = cache_with_tree("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Kv(KvOp::Get { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A TTL probe on a governed collection discloses that a hidden key
/// exists.
#[test]
fn get_ttl_is_refused_under_a_tree() {
    let cache = cache_with_tree("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::GetTtl {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
    });
    assert_refused(apply(&mut plan, &cache), "sessions");
}

/// A sorted-index read names no collection, so a permission tree anywhere
/// in the tenant refuses it: its ranked keys come from stored rows and
/// carry no slot the subtree filter could go in.
#[test]
fn sorted_index_read_is_refused_under_a_tree() {
    let cache = cache_with_tree("scores");
    let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
        index_name: "leaderboard".into(),
        k: 10,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    match apply(&mut plan, &cache) {
        Err(crate::Error::PolicyUnenforceable { detail }) => {
            assert!(detail.contains("sorted-index"), "got {detail}")
        }
        other => panic!("expected PolicyUnenforceable refusal, got {other:?}"),
    }
}

/// With no tree in the tenant the read is untouched, so an authorized
/// caller sees exactly what it saw before.
#[test]
fn sorted_index_read_without_a_tree_is_untouched() {
    use super::super::plan::test_support::apply_without_tree;

    let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
        index_name: "leaderboard".into(),
        k: 10,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let before = plan.clone();
    assert!(apply_without_tree(&mut plan).is_ok());
    assert_eq!(plan, before);
}

#[test]
fn getset_receives_subtree_filter_and_cas_is_refused_under_tree() {
    let cache = cache_with_tree("sessions");
    let coll =
        nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "sessions");
    let mut getset = PhysicalPlan::Kv(KvOp::GetSet {
        collection: coll.clone(),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        new_value: b"v2".to_vec(),
        surrogate: nodedb_types::Surrogate(1),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(apply(&mut getset, &cache).is_ok());
    match &getset {
        PhysicalPlan::Kv(KvOp::GetSet { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }

    let mut cas = PhysicalPlan::Kv(KvOp::Cas {
        collection: coll,
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        expected: b"v1".to_vec(),
        new_value: b"v2".to_vec(),
        surrogate: nodedb_types::Surrogate(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert_refused(apply(&mut cas, &cache), "sessions");
}

fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
    match check {
        nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
        other => panic!("expected Predicate check, got {other:?}"),
    }
}

#[test]
fn kv_put_delete_and_insert_if_absent_enforce_resource_subtree() {
    let cache = cache_with_tree("sessions");
    let coll =
        nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "sessions");

    let mut put = PhysicalPlan::Kv(KvOp::Put {
        collection: coll.clone(),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(apply(&mut put, &cache).is_ok());
    match &put {
        PhysicalPlan::Kv(KvOp::Put {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut del = PhysicalPlan::Kv(KvOp::Delete {
        collection: coll.clone(),
        keys: vec![b"k1".to_vec()],
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(apply(&mut del, &cache).is_ok());
    match &del {
        PhysicalPlan::Kv(KvOp::Delete {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut bad_iia = PhysicalPlan::Kv(KvOp::InsertIfAbsent {
        collection: coll.clone(),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({ "doc_id": "doc_c" })),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(matches!(
        apply(&mut bad_iia, &cache),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let mut good_iia = PhysicalPlan::Kv(KvOp::InsertIfAbsent {
        collection: coll,
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({ "doc_id": "doc_a" })),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(apply(&mut good_iia, &cache).is_ok());
}

#[test]
fn kv_truncate_refuses_under_tree_and_bypasses_for_superuser() {
    use super::super::plan::test_support::{apply_as, superuser_auth};

    let cache = cache_with_tree("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        restart_identity: false,
    });
    assert_refused(apply(&mut plan, &cache), "sessions");
    assert!(apply_as(&mut plan, &cache, &superuser_auth()).is_ok());
}
