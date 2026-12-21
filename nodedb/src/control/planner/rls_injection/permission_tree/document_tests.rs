use nodedb_physical::physical_plan::DocumentOp;

use super::super::plan::test_support::{
    apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

/// A point get has no pushdown slot, so the subtree lands in the
/// post-fetch slot the handler evaluates.
#[test]
fn point_get_receives_the_subtree_filter() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        document_id: "d1".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Document(DocumentOp::PointGet { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A bulk delete narrows to the delete subtree, which is stricter than the
/// readable one.
#[test]
fn bulk_delete_narrows_to_the_delete_subtree() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        filters: Vec::new(),
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Document(DocumentOp::BulkDelete { filters, .. }) => {
            assert_eq!(
                sorted(injected_resources(filters)),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A MERGE source is narrowed to the readable subtree through its page
/// filter slot, so no row outside the subtree reaches the target.
#[test]
fn merge_source_receives_the_subtree_filter() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Document(DocumentOp::Merge {
        target_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "target",
        ),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs"),
        ),
        source_alias: "s".into(),
        target_join_col: "id".into(),
        source_join_col: "id".into(),
        clauses: Vec::new(),
        returning: None,
        resolved_inserts: None,
        resolved_insert_identities: Vec::new(),
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Document(DocumentOp::Merge {
            source: nodedb_physical::physical_plan::RowSource::DocumentPages(page),
            ..
        }) => {
            assert_eq!(sorted(injected_resources(&page.rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// An index lookup returns index entries with no resource column.
#[test]
fn index_lookup_is_refused_under_a_tree() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Document(DocumentOp::IndexLookup {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        path: "$.email".into(),
        value: "a@b.c".into(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_refused(apply(&mut plan, &cache), "docs");
}

fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
    match check {
        nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
        other => panic!("expected Predicate check, got {other:?}"),
    }
}

#[test]
fn keyed_document_writes_and_deletes_inject_subtree_write_check() {
    let cache = cache_with_tree("docs");
    let coll = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");

    let mut put = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: coll.clone(),
        document_id: "d1".into(),
        value: vec![],
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"d1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        valid_time: Default::default(),
        expected_version: None,
    });

    assert!(apply(&mut put, &cache).is_ok());
    match &put {
        PhysicalPlan::Document(DocumentOp::PointPut {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut del = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: coll,
        document_id: "d1".into(),
        surrogate: Some(nodedb_types::Surrogate::new(1)),
        pk_bytes: b"d1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    });
    assert!(apply(&mut del, &cache).is_ok());
    match &del {
        PhysicalPlan::Document(DocumentOp::PointDelete {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }
}

#[test]
fn document_truncate_refuses_under_tree_and_bypasses_for_superuser() {
    use super::super::plan::test_support::{apply_as, superuser_auth};

    let cache = cache_with_tree("docs");
    let coll = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");
    let mut plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: coll,
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert_refused(apply(&mut plan, &cache), "docs");
    assert!(apply_as(&mut plan, &cache, &superuser_auth()).is_ok());
}

#[test]
fn document_resolved_write_checks_put_resource_column_and_sets_predicate() {
    use nodedb_physical::physical_plan::DocumentResolvedMutation;

    let cache = cache_with_tree("docs");
    let coll = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "docs");
    let make_resolved = |doc_id_val: &str| {
        let body =
            nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({ "doc_id": doc_id_val }));
        PhysicalPlan::Document(DocumentOp::ResolvedWrite {
            mutations: vec![DocumentResolvedMutation::Put {
                collection: coll.clone(),
                document_id: "row1".into(),
                surrogate: nodedb_types::Surrogate::new(1),
                pk_bytes: b"row1".to_vec(),
                value: body,
                precondition: None,
                precondition_valid_time: None,
                resolved_sum_targets: Vec::new(),
                valid_time: Default::default(),
            }],
            response_payload: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        })
    };

    let mut forbidden = make_resolved("doc_c");
    assert!(matches!(
        apply(&mut forbidden, &cache),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let mut allowed = make_resolved("doc_a");
    assert!(apply(&mut allowed, &cache).is_ok());
    match &allowed {
        PhysicalPlan::Document(DocumentOp::ResolvedWrite {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }
}
