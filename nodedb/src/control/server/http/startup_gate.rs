// SPDX-License-Identifier: BUSL-1.1

//! The HTTP gate that holds every non-probe route until the node serves.
//!
//! The HTTP listener serves from early in boot so orchestrator probes can
//! watch startup. Until the startup gate reports [`HealthState::Ok`], only
//! these routes answer:
//!
//! - `/healthz`, which reports `starting` with `503`;
//! - `/health/*` (liveness, readiness, drain);
//! - `/metrics`.
//!
//! Every other route, an unmatched path included, returns `503` with a
//! `starting` body. The one readiness signal is the startup phase, read
//! through [`observe`]: the node is ready at [`StartupPhase::Serving`], which
//! boot enters where it opens the client protocols.
//!
//! [`StartupPhase::Serving`]: crate::control::startup::StartupPhase::Serving

use axum::extract::State;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use crate::control::startup::health::{HealthState, observe, to_http_response};

use super::auth::AppState;

/// The error text of a route refused while the node boots.
pub const NODE_STARTING: &str = "node is starting";

/// Whether `path` is a probe or metrics route, which answers during boot.
fn answers_during_boot(path: &str) -> bool {
    path == "/healthz" || path.starts_with("/health/") || path == "/metrics"
}

/// Refuse every non-probe route until the node reaches the final phase.
pub(super) async fn startup_gate_middleware(
    State(app_state): State<AppState>,
    req: axum::http::Request<axum::body::Body>,
    next: Next,
) -> Response {
    if answers_during_boot(req.uri().path()) {
        return next.run(req).await;
    }
    let health = observe(&app_state.shared.startup);
    if matches!(health, HealthState::Ok) {
        return next.run(req).await;
    }
    let (status, mut body) = to_http_response(&health);
    if matches!(health, HealthState::Starting { .. }) {
        body["error"] = json!(NODE_STARTING);
    }
    (status, axum::Json(body)).into_response()
}

#[cfg(test)]
#[path = "startup_gate_tests.rs"]
mod tests;
