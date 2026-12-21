// SPDX-License-Identifier: BUSL-1.1

//! This node's lease state, as `/healthz` and the metrics endpoint report it.
//!
//! Boot waits for the first lease before the gates open. A node that later
//! loses its lease refuses every permission-checked statement until it
//! renews. It still serves every other path, so readiness reports it as
//! degraded, with the reason, for as long as it holds no valid lease.

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use crate::control::security::auth_fence::AuthorizationFence;
use crate::control::state::SharedState;

use super::leadership::sole_voter_term;

/// Whether this node can plan permission-checked statements now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseStatus {
    /// A single node: no lease exists and none is needed.
    NotRequired,
    /// The lease is valid for `remaining`.
    Valid { remaining: Duration },
    /// This node leads the metadata group as its only voter and holds a
    /// pinned lease, which has no expiry (see [`super::table`]).
    SoleVoter,
    /// No valid lease. `expired_for` is how long ago the last one ended, or
    /// `None` when no lease was ever granted.
    Invalid { expired_for: Option<Duration> },
}

impl LeaseStatus {
    /// Whether this node can plan permission-checked statements.
    pub fn admits_planning(&self) -> bool {
        !matches!(self, Self::Invalid { .. })
    }
}

/// The lease state of this node at `now`.
pub fn lease_status(state: &SharedState, now: Instant) -> LeaseStatus {
    lease_status_of(
        &state.authorization_fence,
        || sole_voter_term(state),
        state.node_id,
        now,
    )
}

/// The lease state of node `node_id` at `now`.
///
/// `sole_voter_term` returns the term in which this node leads the metadata
/// group as its only voter. It runs only when the bounded lease is not
/// valid, so the planning path reads the Raft status only after a lapse.
pub(crate) fn lease_status_of(
    fence: &AuthorizationFence,
    sole_voter_term: impl FnOnce() -> Option<u64>,
    node_id: u64,
    now: Instant,
) -> LeaseStatus {
    if fence.timing().is_none() {
        return LeaseStatus::NotRequired;
    }
    let valid_until = fence.holder().valid_until();
    if let Some(until) = valid_until.filter(|until| now < *until) {
        return LeaseStatus::Valid {
            remaining: until - now,
        };
    }
    let pinned = sole_voter_term().is_some_and(|term| {
        fence
            .leader()
            .is_some_and(|service| service.holds_pinned_lease(term, node_id))
    });
    if pinned {
        return LeaseStatus::SoleVoter;
    }
    LeaseStatus::Invalid {
        expired_for: valid_until.map(|until| now.saturating_duration_since(until)),
    }
}

/// Wait until this node can plan permission-checked statements, or refuse
/// once `timeout` passes.
///
/// `timeout` is a hard deadline on the first lease grant, not the metadata
/// group's stall bound. The two waits end differently: the stall bound resets
/// every time the group applies an entry, and this one never does, so a caller
/// that has no reason of its own passes its own constant rather than the one
/// the group uses.
pub async fn await_planning_admitted(state: &SharedState, timeout: Duration) -> crate::Result<()> {
    if planning_admitted_within(state, timeout).await {
        return Ok(());
    }
    Err(crate::Error::AuthorizationStateBehind {
        detail: format!(
            "no authorization lease was granted within {timeout:?}; last renewal: {}",
            state.authorization_fence.holder().last_attempt()
        ),
    })
}

/// Wait at most `within` until this node can plan permission-checked
/// statements, and return whether it can. Each renewal round wakes the
/// wait, so it ends as soon as a round grants a lease.
pub async fn planning_admitted_within(state: &SharedState, within: Duration) -> bool {
    admitted_within(
        &state.authorization_fence,
        || sole_voter_term(state),
        state.node_id,
        within,
    )
    .await
}

/// [`planning_admitted_within`] for node `node_id` behind `fence`.
pub(crate) async fn admitted_within(
    fence: &AuthorizationFence,
    sole_voter_term: impl Fn() -> Option<u64>,
    node_id: u64,
    within: Duration,
) -> bool {
    let admitted =
        || lease_status_of(fence, &sole_voter_term, node_id, Instant::now()).admits_planning();
    if admitted() {
        return true;
    }
    let deadline = tokio::time::Instant::now() + within;
    // Subscribed before the next check, so no round between the two is missed.
    let mut rounds = fence.holder().subscribe_rounds();
    loop {
        if admitted() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::select! {
            changed = rounds.changed() => {
                // The holder lives as long as `fence`, so its sender does too.
                // Without one, only the deadline is left to wait for.
                if changed.is_err() {
                    tokio::time::sleep_until(deadline).await;
                }
            }
            _ = tokio::time::sleep_until(deadline) => {}
        }
    }
}

/// Append the lease gauges. A single node holds no lease and emits none.
///
/// - `nodedb_authorization_lease_valid`: 1 while the lease is valid, else 0.
/// - `nodedb_authorization_lease_remaining_seconds`: time left on the lease,
///   0 without one, `+Inf` for a pinned lease.
pub fn render_prometheus(state: &SharedState, out: &mut String) {
    render_status(lease_status(state, Instant::now()), out);
}

fn render_status(status: LeaseStatus, out: &mut String) {
    let (valid, remaining) = match status {
        LeaseStatus::NotRequired => return,
        LeaseStatus::Valid { remaining } => (1, remaining.as_secs_f64()),
        LeaseStatus::SoleVoter => (1, f64::INFINITY),
        LeaseStatus::Invalid { .. } => (0, 0.0),
    };
    let _ = writeln!(
        out,
        "# HELP nodedb_authorization_lease_valid Whether this node holds a valid \
         authorization lease and can plan permission-checked statements\n\
         # TYPE nodedb_authorization_lease_valid gauge\n\
         nodedb_authorization_lease_valid {valid}\n\
         # HELP nodedb_authorization_lease_remaining_seconds Time left on this \
         node's authorization lease\n\
         # TYPE nodedb_authorization_lease_remaining_seconds gauge\n\
         nodedb_authorization_lease_remaining_seconds {}",
        prometheus_float(remaining)
    );
}

/// A gauge value in the Prometheus text format, which spells infinity `+Inf`.
fn prometheus_float(value: f64) -> String {
    if value.is_infinite() {
        "+Inf".to_string()
    } else {
        value.to_string()
    }
}

#[cfg(test)]
#[path = "status_tests.rs"]
mod tests;
