use nodedb_graph::{AlgoParams, GraphAlgorithm};
use nodedb_physical::physical_plan::GraphOp;

use super::super::plan::test_support::{
    apply, apply_without_tree, assert_refused, cache_with_tree,
};
use crate::bridge::envelope::PhysicalPlan;

fn neighbors(collection: Option<&str>) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::Neighbors {
        collection: collection
            .map(|c| nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, c)),
        node_id: "n1".into(),
        edge_labels: Vec::new(),
        direction: nodedb_types::graph::Direction::Out,
        rls_filters: Vec::new(),
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    })
}

/// A traversal over a governed collection discloses topology the subtree
/// filter cannot narrow, so it is refused.
#[test]
fn traversal_is_refused_under_a_tree() {
    let cache = cache_with_tree("docs");
    let mut plan = neighbors(Some("docs"));
    assert_refused(apply(&mut plan, &cache), "docs");
}

/// A traversal that names no collection has no tree to resolve.
#[test]
fn unscoped_traversal_is_untouched() {
    let cache = cache_with_tree("docs");
    let mut plan = neighbors(None);
    let before = plan.clone();
    assert!(apply(&mut plan, &cache).is_ok());
    assert_eq!(plan, before);
}

/// …and with no tree registered at all, the scoped form runs untouched.
#[test]
fn traversal_without_a_tree_is_untouched() {
    let mut plan = neighbors(Some("docs"));
    let before = plan.clone();
    assert!(apply_without_tree(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// A graph algorithm runs over every edge of the collection.
#[test]
fn algo_is_refused_under_a_tree() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Graph(GraphOp::Algo {
        algorithm: GraphAlgorithm::PageRank,
        params: AlgoParams {
            collection: "docs".into(),
            edge_label: None,
            damping: None,
            max_iterations: None,
            tolerance: None,
            source_node: None,
            sample_size: None,
            direction: None,
            resolution: None,
            mode: None,
            personalization_vector: None,
        },
        stage: nodedb_physical::physical_plan::AlgoStage::Local,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    assert_refused(apply(&mut plan, &cache), "docs");
}

/// Tenant-wide graph stats cannot be narrowed, so any tree refuses them.
#[test]
fn unscoped_stats_is_refused_while_any_tree_applies() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: None,
        as_of: None,
    });
    assert!(matches!(
        apply(&mut plan, &cache),
        Err(crate::Error::PolicyUnenforceable { .. })
    ));
}
