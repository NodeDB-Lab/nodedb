use super::super::types::MissedPolicy;
use super::*;

fn make_schedule(name: &str, target: Option<&str>, scope: ScheduleScope) -> ScheduleDef {
    ScheduleDef {
        database_id: 0,
        tenant_id: 1,
        name: name.into(),
        cron_expr: "* * * * *".into(),
        body_sql: "SELECT 1".into(),
        scope,
        missed_policy: MissedPolicy::Skip,
        allow_overlap: true,
        enabled: true,
        target_collection: target.map(|s| s.to_string()),
        owner: "admin".into(),
        created_at: 0,
    }
}

#[tokio::test]
async fn local_scope_always_fires() {
    let sched = make_schedule("local_job", Some("orders"), ScheduleScope::Local);
    // Even if we had cluster routing, LOCAL always fires.
    let dir = tempfile::tempdir().unwrap();
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    assert!(should_fire_on_this_node(&sched, &state));
}

#[tokio::test]
async fn an_unwired_node_fires_nothing() {
    let sched = make_schedule("normal_job", Some("orders"), ScheduleScope::Normal);
    let dir = tempfile::tempdir().unwrap();
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    assert!(state.cluster_routing.is_none());
    assert!(!should_fire_on_this_node(&sched, &state));
    assert!(!is_raft_group_healthy(&sched, &state));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_one_node_cluster_fires_its_collection_schedules() {
    let sched = make_schedule("normal_job", Some("orders"), ScheduleScope::Normal);
    let cluster = crate::control::cluster::test_one_node::boot().await;
    assert!(should_fire_on_this_node(&sched, &cluster.state));
    cluster.shutdown().await;
}

#[tokio::test]
async fn local_scope_healthy_without_raft() {
    let sched = make_schedule("local_job", None, ScheduleScope::Local);
    let dir = tempfile::tempdir().unwrap();
    let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
    assert!(is_raft_group_healthy(&sched, &state));
}
