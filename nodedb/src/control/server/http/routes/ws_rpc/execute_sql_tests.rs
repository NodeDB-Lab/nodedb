// SPDX-License-Identifier: BUSL-1.1

use crate::bridge::dispatch::Dispatcher;
use crate::control::planner::context::QueryContext as PlannerQueryContext;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

use super::*;

async fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn regular_identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "regular-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

#[tokio::test]
async fn blacklisted_peer_ip_is_rejected() {
    let (state, _dir) = test_state().await;
    let identity = regular_identity(9101);
    state
        .blacklist
        .blacklist_ip("203.0.113.0/24", "test ban", "admin", 0)
        .expect("blacklist CIDR range");

    let query_ctx = PlannerQueryContext::for_state(&state);
    let trace_id = TraceId::generate();

    let result = execute_sql(
        &state,
        &query_ctx,
        &identity,
        DatabaseId::DEFAULT,
        "SELECT 1",
        trace_id,
        "203.0.113.42:54321",
    )
    .await;

    let error = result.expect_err("blacklisted peer IP must be rejected");
    let message = error.to_string();
    assert!(
        message.contains("IP blacklisted"),
        "expected an IP-blacklist rejection, got: {message}"
    );
}

#[tokio::test]
async fn non_blacklisted_peer_ip_passes_blacklist_gate() {
    let (state, _dir) = test_state().await;
    let identity = regular_identity(9102);
    state
        .blacklist
        .blacklist_ip("203.0.113.0/24", "test ban", "admin", 0)
        .expect("blacklist CIDR range");

    let query_ctx = PlannerQueryContext::for_state(&state);
    let trace_id = TraceId::generate();

    let result = execute_sql(
        &state,
        &query_ctx,
        &identity,
        DatabaseId::DEFAULT,
        "SELECT 1",
        trace_id,
        "198.51.100.7:54321",
    )
    .await;

    if let Err(error) = result {
        let message = error.to_string();
        assert!(
            !message.contains("IP blacklisted"),
            "peer outside the blacklisted range must not be rejected by the IP check, got: {message}"
        );
    }
}

fn kv_get_plan() -> crate::bridge::envelope::PhysicalPlan {
    crate::bridge::envelope::PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn scope_for<'a>(
    identity: &'a AuthenticatedIdentity,
    state: &'a SharedState,
) -> RequestAuthScope<'a> {
    RequestAuthScope::for_database(identity, state.auth_stores(), DatabaseId::DEFAULT)
        .expect("resolve request scope")
}

#[tokio::test]
async fn meter_task_disabled_by_default_records_nothing() {
    let (state, _dir) = test_state().await;
    assert!(!state.metering_config.enabled, "default is disabled");
    let identity = regular_identity(9201);
    let scope = scope_for(&identity, &state);
    let info = Some(PlanMeteringInfo::extract(&kv_get_plan()));
    let results = vec![serde_json::Value::Null; 3];

    meter_task(&state, &scope, &info, 0, &results);

    assert_eq!(state.usage_counter.total_tokens(), 0);
}

#[tokio::test]
async fn meter_task_enabled_records_one_event_with_row_delta() {
    let (mut state, _dir) = test_state().await;
    std::sync::Arc::get_mut(&mut state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;
    let identity = regular_identity(9202);
    let scope = scope_for(&identity, &state);
    let info = metering_enabled_info(&state, &kv_get_plan());
    let results = vec![serde_json::Value::Null; 5];

    meter_task(&state, &scope, &info, 2, &results);

    let events = state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
    let expected_cost = state
        .metering_config
        .operation_costs
        .get("kv_scan")
        .copied()
        .unwrap_or(1);
    assert_eq!(events[0].tokens, expected_cost * 3);
}

fn metering_enabled_info(
    state: &SharedState,
    plan: &crate::bridge::envelope::PhysicalPlan,
) -> Option<PlanMeteringInfo> {
    state
        .metering_config
        .enabled
        .then(|| PlanMeteringInfo::extract(plan))
}
