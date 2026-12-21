use super::*;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

#[test]
fn route_decision_equality() {
    assert_eq!(RouteDecision::Local, RouteDecision::Local);
    assert_ne!(
        RouteDecision::Remote {
            node_id: 1,
            vshard_id: 0
        },
        RouteDecision::Local
    );
}

#[test]
fn task_route_holds_plan() {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "test",
        ),
        key: b"k".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let route = TaskRoute {
        plan: plan.clone(),
        decision: RouteDecision::Local,
        vshard_id: 0,
    };
    assert_eq!(route.decision, RouteDecision::Local);
    assert_eq!(route.plan, plan);
}
