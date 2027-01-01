use nodedb_physical::physical_plan::{DocumentOp, QueryOp};

use super::super::plan::test_support::{
    apply, assert_refused, cache_with_tree, injected_resources, readable, sorted,
};
use crate::bridge::envelope::PhysicalPlan;

/// Both recursion predicates receive the subtree: filtering only the seed
/// would let a later round pull the excluded rows back in.
#[test]
fn recursive_scan_filters_every_round() {
    let cache = cache_with_tree("tree");
    let mut plan = PhysicalPlan::Query(QueryOp::RecursiveScan {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "tree",
        ),
        rls_filters: Vec::new(),
        base_filters: Vec::new(),
        recursive_filters: Vec::new(),
        join_link: None,
        max_iterations: 10,
        distinct: false,
        limit: 0,
        step: nodedb_physical::physical_plan::RecursiveStep::default(),
        input: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Query(QueryOp::RecursiveScan {
            rls_filters,
            base_filters,
            recursive_filters,
            ..
        }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
            assert!(base_filters.is_empty());
            assert!(recursive_filters.is_empty());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A refusable op hidden in a join's inline bitmap sub-plan is walked
/// into.
#[test]
fn hash_join_bitmap_child_is_walked() {
    let cache = cache_with_tree("users");
    let mut plan = PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "orders",
        ),
        right_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "items",
        ),
        left_alias: None,
        right_alias: None,
        on: Vec::new(),
        join_type: "inner".into(),
        limit: 0,
        projection: Vec::new(),
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: None,
        right_input: None,
        left_bitmap: Some(Box::new(PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }))),
        right_bitmap: None,
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
        left_rows: Default::default(),
        right_rows: Default::default(),
    });
    assert_refused(apply(&mut plan, &cache), "users");
}

/// The legacy aggregate over a governed collection places the subtree into
/// `rls_filters`.
#[test]
fn aggregate_receives_the_subtree_filter() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Query(QueryOp::Aggregate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        input: None,
        group_by: Vec::new(),
        aggregates: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        having: Vec::new(),
        limit: 0,
        sub_group_by: Vec::new(),
        sub_aggregates: Vec::new(),
        grouping_sets: Vec::new(),
        sort_keys: Vec::new(),
        group_key_aliases: Vec::new(),
    });
    assert!(apply(&mut plan, &cache).is_ok());
    match &plan {
        PhysicalPlan::Query(QueryOp::Aggregate {
            filters,
            rls_filters,
            ..
        }) => {
            assert_eq!(sorted(injected_resources(rls_filters)), readable());
            assert!(filters.is_empty());
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}
