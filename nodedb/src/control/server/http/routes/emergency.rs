// SPDX-License-Identifier: BUSL-1.1

//! Break-glass unlock.
//!
//! `POST /v1/emergency/unlock` with `Authorization: BreakGlass <key>` lifts an
//! `EMERGENCY LOCKDOWN` on this node when no superuser can log in. The route
//! takes no identity, so the lockdown guard never sees it. The
//! [`BreakGlassGuard`](crate::control::security::break_glass::BreakGlassGuard)
//! is its only gate: a key file, a peer allow list and a lockout.
//!
//! A peer outside the allow list, and every request while no key file is
//! configured, gets `404`. A non-loopback peer must use TLS.

use std::net::IpAddr;
use std::time::Instant;

use axum::Json;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::IntoResponse;

use crate::control::security::break_glass::BreakGlassOutcome;
use crate::control::security::risk::client_ip_from_peer;
use crate::control::security::tls_policy::TransportSecurity;
use crate::control::server::http::auth::{ApiError, AppState};
use crate::control::server::http::peer::PeerAddr;
use crate::control::server::http::transport::ClientTransport;
use crate::control::server::shared::ddl::neutral::emergency_status::{
    audit_break_glass_refusal, release_by_break_glass,
};

/// The `Authorization` scheme of the route.
const SCHEME: &str = "BreakGlass ";

fn not_found() -> ApiError {
    ApiError::HttpStatus(404, "not found".into())
}

/// POST /v1/emergency/unlock
pub async fn break_glass_unlock(
    headers: HeaderMap,
    peer: PeerAddr,
    transport: ClientTransport,
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    let guard = state.shared.emergency.break_glass();
    if !guard.is_configured() {
        return Err(not_found());
    }
    let ip: IpAddr = client_ip_from_peer(peer.as_str())
        .and_then(|ip| ip.parse().ok())
        .ok_or_else(not_found)?;
    let key = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix(SCHEME))
        .map(str::trim)
        .filter(|k| !k.is_empty());
    let Some(key) = key else {
        // Without a key the request is no attempt: it is not counted.
        return match guard.probe(ip, Instant::now()) {
            BreakGlassOutcome::Off | BreakGlassOutcome::NotFound => Err(not_found()),
            _ => Err(ApiError::Unauthorized(
                "send `Authorization: BreakGlass <key>`".into(),
            )),
        };
    };
    if !peer_is_loopback(ip) && transport.security() == TransportSecurity::Cleartext {
        return Err(ApiError::HttpStatus(
            403,
            "break-glass needs TLS from a non-loopback peer. Use https.".into(),
        ));
    }
    match guard.check(ip, key, Instant::now()) {
        BreakGlassOutcome::Off | BreakGlassOutcome::NotFound => Err(not_found()),
        BreakGlassOutcome::Locked { retry_after_secs } => {
            audit_break_glass_refusal(&state.shared, peer.as_str(), "locked out");
            Err(ApiError::RateLimited {
                message: "too many wrong break-glass keys from this peer".into(),
                retry_after_secs,
            })
        }
        BreakGlassOutcome::BadKey => {
            audit_break_glass_refusal(&state.shared, peer.as_str(), "wrong key");
            Err(ApiError::Unauthorized("break-glass key refused".into()))
        }
        BreakGlassOutcome::Accepted => {
            let released = release_by_break_glass(&state.shared, peer.as_str()).await;
            Ok(Json(serde_json::json!({
                "unlocked": released.was_locked,
                "replicated": released.replicated,
            })))
        }
    }
}

/// Whether `ip` is a loopback peer. A dual-stack socket reports an IPv4
/// loopback peer as `::ffff:127.0.0.1`.
fn peer_is_loopback(ip: IpAddr) -> bool {
    ip.to_canonical().is_loopback()
}

#[cfg(test)]
mod loopback_tests {
    use super::peer_is_loopback;

    #[test]
    fn a_mapped_ipv4_loopback_is_loopback() {
        assert!(peer_is_loopback("127.0.0.1".parse().unwrap()));
        assert!(peer_is_loopback("::1".parse().unwrap()));
        assert!(peer_is_loopback("::ffff:127.0.0.1".parse().unwrap()));
        assert!(!peer_is_loopback("::ffff:10.0.0.1".parse().unwrap()));
    }
}
