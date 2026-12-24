use nodedb_graph::{AlgoParams, GraphAlgorithm};
use nodedb_physical::physical_plan::GraphOp;

use super::super::plan::test_support::{
    assert_refused, inject, inject_without_policy, store_with_read_policy, store_with_write_policy,
};
use crate::bridge::envelope::PhysicalPlan;
use crate::engine::graph::pattern::ast::MatchQuery;

fn algo_plan(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::Algo {
        algorithm: GraphAlgorithm::PageRank,
        params: AlgoParams {
            collection: collection.into(),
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
    })
}

fn match_plan(collection: Option<&str>) -> PhysicalPlan {
    let query = MatchQuery {
        clauses: Vec::new(),
        where_predicates: Vec::new(),
        return_columns: Vec::new(),
        distinct: false,
        limit: None,
        offset: None,
        order_by: Vec::new(),
        collection: collection.map(str::to_string),
    };
    PhysicalPlan::Graph(GraphOp::Match {
        query: zerompk::to_msgpack_vec(&query).expect("encode match query"),
        frontier_bitmap: None,
        cluster_mode: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    })
}

/// A pattern match scoped to a policed collection is refused.
#[test]
fn scoped_match_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("users");
    let mut plan = match_plan(Some("users"));
    assert_refused(inject(&mut plan, &store), "users");
}

/// …and the same pattern scoped elsewhere still runs.
#[test]
fn match_on_an_unpoliced_collection_runs() {
    let store = store_with_read_policy("users");
    let mut plan = match_plan(Some("orders"));
    assert!(inject(&mut plan, &store).is_ok());
}

/// An unscoped match can traverse anything the tenant holds, so it falls
/// back to the tenant-wide question.
#[test]
fn unscoped_match_falls_back_to_the_tenant_wide_question() {
    let store = store_with_read_policy("users");
    let mut plan = match_plan(None);
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::PlanError { .. })
    ));
}

/// With no policy at all, both match shapes run untouched.
#[test]
fn match_without_a_policy_is_untouched() {
    for collection in [Some("users"), None] {
        let mut plan = match_plan(collection);
        let before = plan.clone();
        assert!(inject_without_policy(&mut plan).is_ok());
        assert_eq!(plan, before);
    }
}

/// An `EdgePut` whose properties are `properties_json` stored as plain
/// MessagePack. An empty string stores no properties.
fn edge_put(collection: &str, properties_json: &str) -> PhysicalPlan {
    let properties = if properties_json.is_empty() {
        Vec::new()
    } else {
        let json: serde_json::Value =
            sonic_rs::from_str(properties_json).expect("test properties are JSON");
        nodedb_types::json_msgpack::json_to_msgpack(&json).expect("encode properties")
    };
    PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        src_id: "a".into(),
        label: "knows".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        properties,
        src_surrogate: nodedb_types::Surrogate::new(1),
        dst_surrogate: nodedb_types::Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    })
}

fn edge_delete(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::EdgeDelete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        src_id: "a".into(),
        label: "knows".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: nodedb_types::Surrogate::new(1),
        dst_surrogate: nodedb_types::Surrogate::new(2),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    })
}

/// The `PROPERTIES` clause is the edge's row image, so a conforming one is
/// admitted at plan time.
#[test]
fn conforming_edge_put_is_admitted() {
    let store = store_with_write_policy("users");
    let mut plan = edge_put("users", r#"{"owner_id":"42"}"#);
    assert!(inject(&mut plan, &store).is_ok());
}

/// …and one whose properties violate the policy fails the statement rather
/// than being persisted unchecked.
#[test]
fn violating_edge_put_is_rejected() {
    let store = store_with_write_policy("users");
    let mut plan = edge_put("users", r#"{"owner_id":"99"}"#);
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// An edge with no `PROPERTIES` carries no field the predicate can test, so
/// it is denied rather than admitted by omission.
#[test]
fn edge_put_without_properties_is_denied_under_a_write_policy() {
    let store = store_with_write_policy("users");
    let mut plan = edge_put("users", "");
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// With no write policy the same edge insert runs untouched, whatever its
/// properties are.
#[test]
fn edge_put_without_a_policy_is_untouched() {
    let mut plan = edge_put("users", "");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// A delete's image is the stored property object, so the compiled
/// predicate ships to the Data Plane instead of the plan being refused.
#[test]
fn edge_delete_carries_the_write_check() {
    let store = store_with_write_policy("users");
    let mut plan = edge_delete("users");
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Graph(GraphOp::EdgeDelete {
            rls_write_check, ..
        }) => assert!(
            rls_write_check.has_predicate(),
            "a governed edge delete must ship the compiled predicate"
        ),
        other => panic!("expected an EdgeDelete plan, got {other:?}"),
    }
}

/// …and an ungoverned collection ships an empty check, which admits
/// everything and costs the Data Plane no pre-image read.
#[test]
fn edge_delete_without_a_policy_records_that_injection_ran() {
    let mut plan = edge_delete("users");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());

    // Stamps `NoPolicyApplies` so the gate can tell the pass ran.
    assert_eq!(
        plan.rls_write_checks(),
        vec![&nodedb_types::RlsWriteCheck::NoPolicyApplies]
    );

    let mut normalized = plan.clone();
    super::super::plan::test_support::reset_write_check(&mut normalized);
    assert_eq!(normalized, before, "nothing else may change");
}

/// A graph algorithm runs over every edge of the collection.
#[test]
fn algo_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("users");
    let mut plan = algo_plan("users");
    assert_refused(inject(&mut plan, &store), "users");
}

/// …and is untouched when no policy applies.
#[test]
fn algo_without_a_policy_is_untouched() {
    let mut plan = algo_plan("users");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// Collection-scoped graph stats count edges of rows the policy hides.
#[test]
fn scoped_stats_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("users");
    let mut plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: Some(nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        )),
        as_of: None,
    });
    assert_refused(inject(&mut plan, &store), "users");
}

/// Tenant-wide stats cannot be narrowed, so any read policy refuses them.
#[test]
fn unscoped_stats_is_refused_while_any_policy_applies() {
    let store = store_with_read_policy("users");
    let mut plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: None,
        as_of: None,
    });
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::PlanError { .. })
    ));
}

/// …and run normally when the tenant has no read policy.
#[test]
fn unscoped_stats_without_a_policy_is_untouched() {
    let mut plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: None,
        as_of: None,
    });
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}
