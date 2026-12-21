use nodedb_physical::physical_plan::TextOp;

use super::super::plan::test_support::{
    apply, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

fn articles() -> nodedb_types::QualifiedCollection {
    nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "articles")
}

/// A BM25 score scan carries the slot, so the subtree filters every row.
#[test]
fn bm25_score_scan_receives_the_subtree_filter() {
    let cache = cache_with_tree("articles");
    let mut plan = PhysicalPlan::Text(TextOp::BM25ScoreScan {
        collection: articles(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: Vec::new(),
        bound: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Text(TextOp::BM25ScoreScan { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A BM25 search does carry the slot, so the subtree is injected.
#[test]
fn search_receives_the_subtree_filter() {
    let cache = cache_with_tree("articles");
    let mut plan = PhysicalPlan::Text(TextOp::Search {
        collection: articles(),
        field: None,
        query: "rust".into(),
        top_k: 10,
        mode: nodedb_types::text_search::QueryMode::And,
        fuzzy: false,
        prefilter: None,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Text(TextOp::Search { rls_filters, .. }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}
