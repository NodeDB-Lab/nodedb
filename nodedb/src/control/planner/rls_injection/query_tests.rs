use nodedb_physical::physical_plan::{DocumentOp, QueryOp};

use super::super::plan::test_support::{assert_refused, inject, store_with_read_policy};
use crate::bridge::envelope::PhysicalPlan;

/// Both recursion predicates receive the policy: filtering only the seed
/// would let a later round pull the excluded rows back in.
#[test]
fn recursive_scan_filters_every_round() {
    let store = store_with_read_policy("tree");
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
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Query(QueryOp::RecursiveScan {
            rls_filters,
            base_filters,
            recursive_filters,
            ..
        }) => {
            assert!(!rls_filters.is_empty(), "policy must populate rls_filters");
            assert!(
                base_filters.is_empty(),
                "user base_filters must remain clean"
            );
            assert!(
                recursive_filters.is_empty(),
                "user recursive_filters must remain clean"
            );
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// Facet counts are computed over the filtered rows, so the policy goes
/// into `rls_filters`.
#[test]
fn facet_counts_receive_the_policy_filter() {
    let store = store_with_read_policy("items");
    let mut plan = PhysicalPlan::Query(QueryOp::FacetCounts {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "items",
        ),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        fields: vec!["colour".into()],
        limit_per_facet: 0,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Query(QueryOp::FacetCounts {
            filters,
            rls_filters,
            ..
        }) => {
            assert!(!rls_filters.is_empty(), "policy filter must be injected");
            assert!(filters.is_empty(), "user filters must remain untouched");
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A refusable op hidden in a join's inline bitmap sub-plan is walked into.
#[test]
fn hash_join_bitmap_child_is_walked() {
    let store = store_with_read_policy("users");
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
    assert_refused(inject(&mut plan, &store), "users");
}
