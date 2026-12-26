use nodedb_physical::physical_plan::{DocumentOp, VectorOp};

use super::super::plan::test_support::{
    apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

fn search_with_prefilter(collection: &str, prefilter: Option<PhysicalPlan>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::Search {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        query_vector: vec![0.1, 0.2],
        top_k: Some(4),
        ef_search: 0,
        metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
        filter_bitmap: None,
        field_name: String::new(),
        rls_filters: Vec::new(),
        filters: Vec::new(),
        inline_prefilter_plan: prefilter.map(Box::new),
        ann_options: Default::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

/// A vector search over a governed collection was previously unlisted and
/// returned neighbours from the whole collection. It is now narrowed to
/// the readable subtree.
#[test]
fn search_is_narrowed_to_the_readable_subtree() {
    let cache = cache_with_tree("embeddings");
    let mut plan = search_with_prefilter("embeddings", None);
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Vector(VectorOp::Search { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// The prefilter sub-plan is a real read of its own collection, so a
/// refusable op nested there is still caught.
#[test]
fn inline_prefilter_plan_is_walked() {
    let cache = cache_with_tree("users");
    let mut plan = search_with_prefilter(
        "embeddings",
        Some(PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        })),
    );
    assert_refused(apply(&mut plan, &cache), "users");
}

/// A sparse search over a governed collection is narrowed to the
/// readable subtree through its filter.
#[test]
fn sparse_search_is_narrowed_to_the_readable_subtree() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Vector(VectorOp::SparseSearch {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        field_name: "sparse".into(),
        query_entries: vec![(1, 1.0)],
        top_k: Some(5),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Vector(VectorOp::SparseSearch {
            rls_filters,
            filters,
            ..
        }) => {
            assert!(filters.is_empty(), "user filters must remain untouched");
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

fn value_map_bytes(doc_id: &str) -> Vec<u8> {
    let map = std::collections::HashMap::from([(
        "doc_id".to_string(),
        nodedb_types::Value::String(doc_id.to_owned()),
    )]);
    zerompk::to_msgpack_vec(&map).expect("encode payload")
}

fn write_predicate_bytes(check: &nodedb_types::RlsWriteCheck) -> &[u8] {
    match check {
        nodedb_types::RlsWriteCheck::Predicate(bytes) => bytes.as_slice(),
        other => panic!("expected Predicate check, got {other:?}"),
    }
}

#[test]
fn vector_primary_writes_check_resource_column_and_truncate_refuses() {
    use nodedb_physical::physical_plan::{VectorResolvedMutation, VectorWriteTargets};

    use super::super::plan::test_support::{apply_as, superuser_auth};

    let cache = cache_with_tree("embeddings");
    let coll =
        nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "embeddings");

    let mut bad_insert = PhysicalPlan::Vector(VectorOp::DirectInsert {
        collection: coll.clone(),
        field: "emb".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"k1".to_vec(),
        vector: vec![0.1, 0.2],
        payload: value_map_bytes("doc_c"),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(matches!(
        apply(&mut bad_insert, &cache),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let mut good_upsert = PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: coll.clone(),
        field: "emb".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"k1".to_vec(),
        vector: vec![0.1, 0.2],
        payload: value_map_bytes("doc_a"),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(apply(&mut good_upsert, &cache).is_ok());
    match &good_upsert {
        PhysicalPlan::Vector(VectorOp::DirectUpsert {
            rls_write_check, ..
        }) => {
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut bad_resolved_del = PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
        collection: coll.clone(),
        field: "emb".into(),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        mutations: vec![VectorResolvedMutation::Delete {
            surrogate: nodedb_types::Surrogate::new(1),
            old_payload: value_map_bytes("doc_c"),
        }],
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    assert!(matches!(
        apply(&mut bad_resolved_del, &cache),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    let mut direct_del = PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: coll.clone(),
        field: "emb".into(),
        targets: VectorWriteTargets::Predicate(Vec::new()),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(apply(&mut direct_del, &cache).is_ok());
    match &direct_del {
        PhysicalPlan::Vector(VectorOp::DirectDelete {
            targets: VectorWriteTargets::Predicate(filters),
            rls_write_check,
            ..
        }) => {
            assert_eq!(
                sorted(injected_resources(filters)),
                vec!["doc_a".to_owned()]
            );
            assert_eq!(
                sorted(injected_resources(write_predicate_bytes(rls_write_check))),
                vec!["doc_a".to_owned()]
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut trunc = PhysicalPlan::Vector(VectorOp::DirectTruncate {
        collection: coll,
        field: "emb".into(),
        restart_identity: false,
    });
    assert_refused(apply(&mut trunc, &cache), "embeddings");
    assert!(apply_as(&mut trunc, &cache, &superuser_auth()).is_ok());
}
