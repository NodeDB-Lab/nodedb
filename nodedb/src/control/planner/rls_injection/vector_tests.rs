use nodedb_physical::physical_plan::{DocumentOp, VectorOp};

use super::super::plan::test_support::{
    assert_refused, assert_write_refused, inject, inject_without_policy, store_with_read_policy,
    store_with_write_policy,
};
use crate::bridge::envelope::PhysicalPlan;

fn vector_insert(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::Insert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        vector: vec![0.0],
        dim: 1,
        field_name: String::new(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: None,
        provenance: None,
    })
}

/// Indexing a row the policy hides makes it reachable by search, which is
/// the disclosure the policy exists to prevent — and the plan carries an
/// embedding, not the row body, so nothing here can be evaluated.
#[test]
fn vector_insert_is_refused_under_a_write_policy() {
    let store = store_with_write_policy("docs");
    let mut plan = vector_insert("docs");
    assert_write_refused(inject(&mut plan, &store), "docs");
}

/// …and is untouched when no policy applies.
#[test]
fn vector_insert_without_a_policy_is_untouched() {
    let mut plan = vector_insert("docs");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

fn vector_truncate(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectTruncate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        field: "vec".into(),
        restart_identity: false,
    })
}

/// A truncate reads no row, so nothing exists for the write policy to
/// decide against; it is refused like `KvOp::Truncate`.
#[test]
fn vector_truncate_is_refused_under_a_write_policy() {
    let store = store_with_write_policy("docs");
    let mut plan = vector_truncate("docs");
    assert_write_refused(inject(&mut plan, &store), "docs");
}

#[test]
fn vector_truncate_without_a_policy_is_untouched() {
    let mut plan = vector_truncate("docs");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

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

/// The prefilter sub-plan is a real read of its own collection, so a
/// refusable op nested there is still caught.
#[test]
fn inline_prefilter_plan_is_walked() {
    let store = store_with_read_policy("users");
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
    assert_refused(inject(&mut plan, &store), "users");
}

fn direct_upsert(collection: &str, payload: &[(&str, &str)]) -> PhysicalPlan {
    let map: std::collections::HashMap<String, nodedb_types::Value> = payload
        .iter()
        .map(|(k, v)| ((*k).to_string(), nodedb_types::Value::String((*v).into())))
        .collect();
    let payload = if map.is_empty() {
        Vec::new()
    } else {
        zerompk::to_msgpack_vec(&map).expect("encode payload")
    };
    PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        field: "emb".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: Vec::new(),
        vector: vec![0.1, 0.2],
        payload,
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })
}

/// A vector-primary row lives only in this op, so its payload image is
/// decided here and a conforming one is admitted.
///
/// The payload is built exactly as the planner builds it — a zerompk
/// `HashMap<String, Value>`, whose values are tag-prefixed arrays — so this
/// also pins that the image is transcoded before evaluation. Handing those
/// bytes to the row evaluator raw rejects every row, conforming or not.
#[test]
fn conforming_direct_upsert_is_admitted() {
    let store = store_with_write_policy("docs");
    let mut plan = direct_upsert("docs", &[("owner_id", "42")]);
    assert!(inject(&mut plan, &store).is_ok());
}

/// …and a violating payload fails the statement.
#[test]
fn violating_direct_upsert_is_rejected() {
    let store = store_with_write_policy("docs");
    let mut plan = direct_upsert("docs", &[("owner_id", "99")]);
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// `payload` carries what the statement wrote, so a row that omits the
/// governed column gives the predicate nothing to test and fails closed.
/// Pinned so the behavior is stated rather than discovered.
#[test]
fn direct_upsert_denies_when_the_statement_omits_the_governed_column() {
    let store = store_with_write_policy("docs");
    let mut plan = direct_upsert("docs", &[("region", "eu")]);
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// With no write policy the same upsert runs with its payload, filters,
/// and patch untouched; only the write-check slot is stamped as decided.
#[test]
fn direct_upsert_without_a_policy_is_untouched() {
    let mut plan = direct_upsert("docs", &[("region", "eu")]);
    let mut before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    if let PhysicalPlan::Vector(VectorOp::DirectUpsert {
        rls_write_check, ..
    }) = &mut before
    {
        *rls_write_check = nodedb_types::RlsWriteCheck::decided_earlier_in_request();
    }
    assert_eq!(plan, before);
}

fn sparse_search(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::SparseSearch {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        field_name: "sparse".into(),
        query_entries: vec![(1, 1.0)],
        top_k: Some(5),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

/// A read policy lands in `rls_filters` (separate from user `WHERE` in
/// `filters`), narrowing the candidates before the top-k cut.
#[test]
fn sparse_search_carries_the_read_policy_in_its_filter() {
    let store = store_with_read_policy("docs");
    let mut plan = sparse_search("docs");
    assert!(inject(&mut plan, &store).is_ok());
    let PhysicalPlan::Vector(VectorOp::SparseSearch {
        rls_filters,
        filters,
        ..
    }) = &plan
    else {
        panic!("expected SparseSearch, got {plan:?}");
    };
    assert!(filters.is_empty(), "user filters must remain untouched");
    let rls_filters: Vec<crate::bridge::scan_filter::ScanFilter> =
        zerompk::from_msgpack(rls_filters).expect("decode injected rls_filters");
    assert!(
        rls_filters.iter().any(|f| f.field == "owner_id"),
        "the policy predicate must populate rls_filters: {rls_filters:?}"
    );
}

/// The same search is untouched when no policy applies.
#[test]
fn sparse_search_without_a_policy_is_untouched() {
    let mut plan = sparse_search("docs");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}
