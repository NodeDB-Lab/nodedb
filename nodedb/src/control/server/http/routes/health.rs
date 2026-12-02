// SPDX-License-Identifier: BUSL-1.1

//! Health check endpoints.
//!
//! | Endpoint          | Method | Purpose                     | k8s probe     |
//! |-------------------|--------|-----------------------------|---------------|
//! | `/healthz`        | GET    | Ready to serve traffic      | readiness     |
//! | `/health/live`    | GET    | Process alive (always 200)  | liveness      |
//! | `/health/ready`   | GET    | WAL recovered, serving      | readiness alt |
//! | `/health/drain`   | POST   | Trigger graceful drain      | preStop hook  |

use std::sync::atomic::Ordering;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use nodedb_cluster::ClusterInfoSnapshot;
use nodedb_cluster::calvin::SEQUENCER_GROUP_ID;
use serde_json::json;

use super::super::admission::{admit_without_rate_limit, identity_database};
use super::super::auth::{ApiError, AppState, ResolvedIdentity};
use super::super::peer::PeerAddr;

/// GET /health/live — unconditional liveness probe.
///
/// Always returns 200. If this endpoint fails to respond, the
/// process is dead and must be restarted. No internal state is
/// checked — the mere ability to respond proves the event loop and
/// HTTP listener are alive.
pub async fn live() -> impl IntoResponse {
    (StatusCode::OK, axum::Json(json!({ "status": "alive" })))
}

/// GET /healthz — k8s-style readiness probe.
///
/// Returns `200 OK` when the node has reached `Serving`, is
/// serving traffic, is NOT draining/decommissioned, and — on a node that
/// runs a Calvin sequencer — can actually sequence a cross-shard write.
/// Returns `503 Service Unavailable` otherwise.
///
/// Every condition is evaluated live on each call, not latched: sequencer
/// leadership and the epoch seed can both be lost long after `Serving`.
pub async fn healthz(State(state): State<AppState>) -> impl IntoResponse {
    // The coordinator signals this canonical watch before progressing drain
    // phases, so readiness must fail immediately even before lifecycle state
    // has been updated by other shutdown participants.
    if state.shared.shutdown.is_shutdown() {
        let body = json!({
            "status": "draining",
            "reason": "shutdown_signaled",
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // One snapshot, shared by the decommission check and the sequencer
    // serve-readiness check below — it walks every hosted Raft group, and
    // `/healthz` is polled.
    let cluster = state
        .shared
        .cluster_observer
        .get()
        .map(|obs| obs.snapshot());

    // Check decommission state via the cluster observer (if present).
    if let Some(snap) = cluster.as_ref() {
        let label = snap.lifecycle_label();
        if label == "draining" || label == "decommissioned" || label == "failed" {
            let body = json!({
                "status": "draining",
                "lifecycle": label,
                "node_id": state.shared.node_id,
            });
            return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
        }
    }
    // A permanently wedged metadata applier is invisible to the startup gate:
    // the node booted cleanly and only stopped making progress afterwards. It
    // must fail readiness anyway, or it keeps taking traffic that can only end
    // in a descriptor-lease timeout naming nothing about the real cause.
    if let Some(report) = state.shared.metadata_apply_wedge.report() {
        let body = json!({
            "status": "failed",
            "reason": "metadata_apply_wedged",
            "node_id": state.shared.node_id,
            "raft_index": report.raft_index,
            "last_applied_watermark": report.last_applied_watermark,
            "entry_kind": report.entry_kind,
            "error": report.error,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // A halted sequencer leaves the node serving everything that does not route
    // through Calvin, so the startup gate and every read path still look fine.
    // Report it anyway: silently dropping a whole write class is exactly what an
    // operator needs told, and it is the reason nothing takes this node out of
    // rotation on its own.
    if let Some(halt) = state.shared.sequencer_halt.report() {
        let body = json!({
            "status": "degraded",
            "reason": "sequencer_halted",
            "node_id": state.shared.node_id,
            "expected_epoch": halt.expected_epoch,
            "found_epoch": halt.found_epoch,
            "txns_in_batch": halt.txns_in_batch,
            "raft_index": halt.raft_index,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // A halted Calvin scheduler holds one vShard's sequenced txns unapplied.
    // The node serves everything else, so it reports degraded, like a halted
    // sequencer.
    if let Some(halt) = state.shared.sequencer_halt.apply_halt().report() {
        let body = json!({
            "status": "degraded",
            "reason": "calvin_apply_halted",
            "node_id": state.shared.node_id,
            "vshard_id": halt.vshard_id,
            "epoch": halt.epoch,
            "position": halt.position,
            "halt_reason": halt.reason,
            "step": halt.step,
            "error": halt.error,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // A fail-stopped group disk takes this node's replica of the group out,
    // and the other replicas carry the group. The node serves everything
    // else, so it reports degraded.
    if let Some(halt) = state
        .shared
        .raft_disk_halts
        .get()
        .and_then(|halts| halts.report())
    {
        let body = json!({
            "status": "degraded",
            "reason": "raft_group_disk_failed",
            "node_id": state.shared.node_id,
            "group_id": halt.group_id,
            "error": halt.error,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // A WAL latched read-only after OutOfSpace / DurabilityLost / Sealed keeps
    // reads serving, while all writes fail admission until restart.
    if state.shared.wal.is_read_only() {
        let body = json!({
            "status": "degraded",
            "reason": "wal_out_of_space",
            "wal_read_only": true,
            "node_id": state.shared.node_id,
            "detail": state.shared.wal.read_only_detail(),
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    // A fail-stopped core refuses every request routed to it: its state is
    // unknown until restart. The other cores serve, so the node is degraded.
    if let Some(stops) = state
        .shared
        .system_metrics
        .as_ref()
        .map(|metrics| &metrics.core_fail_stops)
        && let Some(report) = stops.report()
    {
        let (status, mut body) = crate::control::metrics::system::core_fail_stop::to_http_response(
            report,
            stops.stopped_cores(),
        );
        body["node_id"] = json!(state.shared.node_id);
        return (status, axum::Json(body));
    }

    // A core that stops completing event-loop iterations panics nothing, so
    // the per-core panic watchdog stays quiet and every other check above
    // still passes. Fail readiness and name the cores: work routed to a
    // stalled core only ever ends in a deadline expiry that says nothing
    // about which core stopped.
    if let Some(stalled_cores) = state.shared.core_stall.report() {
        let (status, mut body) =
            crate::control::cluster::core_stall::to_http_response(&stalled_cores);
        body["node_id"] = json!(state.shared.node_id);
        return (status, axum::Json(body));
    }

    // A write window open past the outcome-floor bound holds the floor, so
    // no checkpoint on this node advances past it. The node serves, so it
    // reports degraded.
    if let Some(body) = outcome_floor_stuck_body(&state, outcome_floor_bound(&state)) {
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }

    let health = crate::control::startup::health::observe(&state.shared.startup);
    let (status, mut body) = crate::control::startup::health::to_http_response(&health);
    // A held window keeps the outcome floor below it by design, so it never
    // degrades readiness. The count shows how many restart replay will reach.
    body["held_windows"] = json!(state.shared.outcome_floor.held_windows());
    body["wal_read_only"] = json!(false);
    // A node that lost its authorization lease refuses permission-checked
    // statements until it renews, and serves everything else. Checked once
    // the startup gate is green: boot holds the gateway until the first lease.
    if status == StatusCode::OK
        && let Some(body) = lease_invalid_body(&state)
    {
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }
    body["authorization_lease"] = json!(lease_label(&state));
    // Checked only once the startup gate is otherwise green, so a node still
    // advancing through phases keeps reporting the phase it is stuck in.
    if status == StatusCode::OK
        && let Some(reason) = sequencer_not_servable(&state, cluster.as_ref())
    {
        let body = json!({
            "status": "starting",
            "reason": reason,
            "node_id": state.shared.node_id,
        });
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body));
    }
    (status, axum::Json(body))
}

/// The lease state `/healthz` reports: `valid`, `invalid`, `sole_voter` for
/// a pinned lease, or `not_required` before `start_raft` installed the lease
/// timing.
fn lease_label(state: &AppState) -> &'static str {
    use crate::control::security::auth_lease::{LeaseStatus, lease_status};
    match lease_status(&state.shared, std::time::Instant::now()) {
        LeaseStatus::NotRequired => "not_required",
        LeaseStatus::Valid { .. } => "valid",
        LeaseStatus::SoleVoter => "sole_voter",
        LeaseStatus::Invalid { .. } => "invalid",
    }
}

/// The degraded body for a node that holds no valid authorization lease, or
/// `None` when it holds one or needs none.
fn lease_invalid_body(state: &AppState) -> Option<serde_json::Value> {
    use crate::control::security::auth_lease::{LeaseStatus, lease_status};
    match lease_status(&state.shared, std::time::Instant::now()) {
        LeaseStatus::NotRequired | LeaseStatus::Valid { .. } | LeaseStatus::SoleVoter => None,
        LeaseStatus::Invalid { expired_for } => Some(json!({
            "status": "degraded",
            "reason": "authorization_lease_invalid",
            "detail": "this node holds no valid authorization lease; it refuses \
                       permission-checked statements until it renews",
            "node_id": state.shared.node_id,
            "lease_expired_ms_ago": expired_for
                .map(|expired| u64::try_from(expired.as_millis()).unwrap_or(u64::MAX)),
        })),
    }
}

/// The degraded body for an outcome floor held past `bound` by a window that
/// is not held, or `None` when no such window exists.
fn outcome_floor_stuck_body(
    state: &AppState,
    bound: std::time::Duration,
) -> Option<serde_json::Value> {
    let floor = &state.shared.outcome_floor;
    let stuck = floor.stuck(bound)?;
    Some(json!({
        "status": "degraded",
        "reason": "outcome_floor_stuck",
        "node_id": state.shared.node_id,
        "outcome_floor": stuck.floor.as_u64(),
        "oldest_window_horizon": stuck.horizon.as_u64(),
        "oldest_window_open_secs": stuck.open_for.as_secs(),
        "open_windows": stuck.open_windows,
        "leaked_windows": floor.leaked_windows(),
        "held_windows": floor.held_windows(),
    }))
}

/// How long a write window can hold the outcome floor before readiness reports
/// it: the longest path from a window's open to its final outcome.
///
/// - A statement write reaches its outcome by the longest statement deadline.
///   Its waits for a committed entry to apply end at that deadline too.
/// - A vector index install waits two core dispatch deadlines.
///
/// A window older than both is stuck.
fn outcome_floor_bound(state: &AppState) -> std::time::Duration {
    let network = &state.shared.tuning.network;
    let statement = std::time::Duration::from_secs(
        network
            .default_deadline_secs
            .max(network.copy_deadline_secs),
    );
    statement.max(crate::control::catalog_entry::post_apply::vector_install_longest_core_wait())
}

/// Why a cross-shard Calvin write will be refused on this node right now,
/// or `None` when one will be accepted.
///
/// Mirrors the two refusals `control::planner::calvin::submit` raises before a
/// transaction ever reaches the inbox, so a client that waits for `/healthz`
/// and then writes cannot be told "ready" and then rejected.
fn sequencer_not_servable(
    state: &AppState,
    cluster: Option<&ClusterInfoSnapshot>,
) -> Option<&'static str> {
    // Same resolution `submit_calvin_routed` performs: a missing group entry is
    // leader 0, which is exactly the state that refuses a submit.
    let leader = cluster?
        .groups
        .iter()
        .find(|g| g.group_id == SEQUENCER_GROUP_ID)
        .map(|g| g.leader_id)
        .unwrap_or(0);
    if leader == 0 {
        return Some("sequencer_leader_pending");
    }

    // A remote leader owns its own seed and queues the forwarded submit until
    // it holds one; only a submit sequenced HERE needs this node's seed.
    if leader == state.shared.node_id {
        let seeded = state
            .shared
            .sequencer_metrics
            .get()
            .is_some_and(|m| m.epoch_seeded.load(Ordering::Relaxed));
        if !seeded {
            return Some("sequencer_epoch_seed_pending");
        }
    }
    None
}

/// GET /health/ready — readiness check: WAL recovered and the `Serving` phase reached.
///
/// Boot recovers the WAL long before it listens on the client protocols, so
/// the WAL alone never makes the node ready.
pub async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    let serving = matches!(
        crate::control::startup::health::observe(&state.shared.startup),
        crate::control::startup::health::HealthState::Ok
    );
    let ready = serving && state.shared.wal.next_lsn().as_u64() > 0;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let body = json!({
        "status": if ready { "ready" } else { "not_ready" },
        "wal_lsn": state.shared.wal.next_lsn().as_u64(),
        "node_id": state.shared.node_id,
    });
    (status, axum::Json(body))
}

/// POST /health/drain — trigger graceful connection drain.
///
/// Initiates the shared phased shutdown coordinator. It signals the canonical
/// `ShutdownWatch` and then drives every registered drain phase. Subsequent
/// `/healthz` calls return 503, which causes the k8s readiness probe to fail
/// and the service mesh to stop routing new connections to this node.
///
/// Designed for use as an authenticated Kubernetes `preStop` hook. In
/// password mode, inject `NODEDB_DRAIN_TOKEN` from a Secret containing a
/// superuser credential:
///
/// ```yaml
/// lifecycle:
///   preStop:
///     exec:
///       command:
///         - /bin/sh
///         - -c
///         - >-
///           curl -fsS -X POST
///           -H "Authorization: Bearer ${NODEDB_DRAIN_TOKEN}"
///           http://127.0.0.1:8080/health/drain
/// ```
pub async fn drain(
    identity: ResolvedIdentity,
    peer: PeerAddr,
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    // Blacklist + account status, no rate limit: a drain is a one-shot
    // lifecycle action a preStop hook must never see throttled, but a
    // blacklisted IP or suspended/banned account must not be able to take a
    // node out of rotation. Runs before the role check so the refusal is on
    // identity alone, as on every other transport.
    admit_without_rate_limit(
        &state,
        &identity.0,
        identity_database(&identity.0),
        peer.as_str(),
    )?;

    // State-changing administrative health actions require authenticated superuser authority.
    if !identity.0.is_superuser() {
        return Err(ApiError::Forbidden("superuser role required".into()));
    }

    tracing::info!(node_id = state.shared.node_id, "drain requested via HTTP");
    // Dropping a Tokio JoinHandle detaches the coordinator task; shutdown
    // progress remains observable through the shared bus.
    drop(state.shutdown_bus.initiate());
    Ok((
        StatusCode::OK,
        axum::Json(json!({
            "status": "draining",
            "node_id": state.shared.node_id,
        })),
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::config::auth::AuthMode;
    use crate::control::cluster::CalvinApplyHalt;
    use crate::control::state::SharedState;
    use crate::wal::WalManager;

    fn app_state(dir: &tempfile::TempDir) -> AppState {
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("health.wal")).expect("open WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let shared = SharedState::new(dispatcher, wal).expect("shared state");
        AppState {
            shutdown_bus: crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown))
                .0,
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
}
