use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::config::auth::AuthMode;
use crate::control::cluster::CalvinApplyHalt;
use crate::control::state::SharedState;
use crate::wal::WalManager;

fn app_state(dir: &tempfile::TempDir) -> AppState {
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("health.wal")).expect("open WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    AppState {
        shutdown_bus: crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown)).0,
        query_ctx: Arc::new(crate::control::planner::context::QueryContext::for_state(
            &shared,
        )),
        shared,
        auth_mode: AuthMode::Trust,
    }
}

async fn healthz_body(state: AppState) -> (StatusCode, serde_json::Value) {
    let response = healthz(State(state)).await.into_response();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read healthz body");
    let body = sonic_rs::from_slice::<serde_json::Value>(&bytes).expect("healthz body is JSON");
    (status, body)
}

#[tokio::test]
async fn healthz_reports_a_fail_stopped_group_disk_as_degraded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    let halts = std::sync::Arc::new(nodedb_cluster::group_disk::GroupDiskHalts::default());
    assert!(state.shared.raft_disk_halts.set(halts.clone()).is_ok());
    let (_, before) = healthz_body(state.clone()).await;
    assert_ne!(before["reason"], "raft_group_disk_failed");

    halts.record(7, "serialize entry: bad bytes".to_string());
    let (status, body) = healthz_body(state).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["reason"], "raft_group_disk_failed");
    assert_eq!(body["group_id"], 7);
}

#[tokio::test]
async fn healthz_reports_a_halted_calvin_scheduler_as_degraded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    state
        .shared
        .sequencer_halt
        .apply_halt()
        .record(CalvinApplyHalt {
            vshard_id: 12,
            epoch: 40,
            position: 3,
            reason: "redo_apply_failed",
            step: "redo_apply",
            error: "the stamped redo install returned Error".to_string(),
        });

    let (status, body) = healthz_body(state).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["reason"], "calvin_apply_halted");
    assert_eq!(body["vshard_id"], 12);
    assert_eq!(body["epoch"], 40);
    assert_eq!(body["position"], 3);
    assert_eq!(body["halt_reason"], "redo_apply_failed");
    assert_eq!(body["step"], "redo_apply");
}

#[tokio::test]
async fn a_node_without_a_valid_lease_reports_degraded_with_the_reason() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    assert!(
        lease_invalid_body(&state).is_none(),
        "a node without lease timing needs no lease"
    );
    let timing = crate::control::security::auth_lease::LeaseTiming::from_raft(
        std::time::Duration::from_millis(1000),
        std::time::Duration::from_millis(100),
    )
    .expect("timing");
    assert!(state.shared.authorization_fence.install_timing(timing));

    let body = lease_invalid_body(&state).expect("no lease was granted");
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["reason"], "authorization_lease_invalid");
    assert!(body["lease_expired_ms_ago"].is_null());

    state
        .shared
        .authorization_fence
        .holder()
        .install(std::time::Instant::now() + std::time::Duration::from_secs(60));
    assert!(lease_invalid_body(&state).is_none());
}

#[tokio::test]
async fn healthz_without_a_calvin_halt_names_no_calvin_halt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);

    let (_status, body) = healthz_body(state).await;

    assert_ne!(body["reason"], "calvin_apply_halted");
}

/// The bound covers the longest statement deadline, and the vector
/// install's two core dispatch deadlines.
#[tokio::test]
async fn the_outcome_floor_bound_covers_every_path_to_a_final_outcome() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    let network = &state.shared.tuning.network;
    let statement = std::time::Duration::from_secs(
        network
            .default_deadline_secs
            .max(network.copy_deadline_secs),
    );
    let vector = crate::control::catalog_entry::post_apply::vector_install_longest_core_wait();

    let bound = outcome_floor_bound(&state);

    assert!(bound >= statement);
    assert!(bound >= vector);
    assert_eq!(bound, statement.max(vector));
}

/// A window open past the bound degrades readiness and names the floor
/// it holds.
#[tokio::test]
async fn a_window_open_past_the_bound_reports_a_stuck_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    let window = state.shared.outcome_floor.open_write();
    window.note_minted(crate::types::Lsn::new(7));
    std::thread::sleep(std::time::Duration::from_millis(2));

    let body = outcome_floor_stuck_body(&state, std::time::Duration::ZERO)
        .expect("the window is older than a zero bound");

    assert_eq!(body["reason"], "outcome_floor_stuck");
    assert_eq!(body["open_windows"], 1);
    assert_eq!(body["oldest_window_horizon"], 1);
    assert_eq!(body["held_windows"], 0);
    window.settle();
    assert!(outcome_floor_stuck_body(&state, std::time::Duration::ZERO).is_none());
}

/// A held window never degrades readiness. The healthz body counts it.
#[tokio::test]
async fn a_held_window_is_reported_without_degrading_readiness() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    let window = state.shared.outcome_floor.open_write();
    window.note_minted(crate::types::Lsn::new(7));
    window.hold();
    std::thread::sleep(std::time::Duration::from_millis(2));

    assert!(outcome_floor_stuck_body(&state, std::time::Duration::ZERO).is_none());
    let (_status, body) = healthz_body(state).await;

    assert_ne!(body["reason"], "outcome_floor_stuck");
    assert_eq!(body["held_windows"], 1);
}

#[tokio::test]
async fn healthz_reports_read_only_wal_as_503_degraded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = app_state(&dir);
    let (before_status, before) = healthz_body(state.clone()).await;
    assert_eq!(before_status, StatusCode::OK);
    assert_eq!(before["wal_read_only"], false);

    state
        .shared
        .wal
        .trip_read_only_for_testing("WAL write failed: no space left on device");
    let (status, body) = healthz_body(state).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["reason"], "wal_out_of_space");
    assert_eq!(body["wal_read_only"], true);
    assert_eq!(body["detail"], "WAL write failed: no space left on device");
}
