// SPDX-License-Identifier: BUSL-1.1

//! This node's lease state, as `/healthz` and the metrics endpoint report it.
//!
//! Boot waits for the first lease before the gates open. A node that later
//! loses its lease refuses every permission-checked statement until it
//! renews. It still serves every other path, so readiness reports it as
//! degraded, with the reason, for as long as it holds no valid lease.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use nodedb_cluster::METADATA_GROUP_ID;
use nodedb_cluster::calvin::SEQUENCER_GROUP_ID;

use crate::control::security::auth_fence::AuthorizationFence;
use crate::control::state::SharedState;

use super::holder::RenewAttempt;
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

/// Poll interval for checking progress while waiting for the first lease.
const ADMISSION_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Wait until this node can plan permission-checked statements, or refuse
/// once `stall_timeout` passes with no coverage or applied-index progress.
///
/// The deadline resets whenever any tracked group advances its reported
/// coverage or local applied index, so a node actively catching up is allowed
/// to finish. When it stalls, the error names the last renewal attempt, the
/// lagging sequencer state (if any), and the remediation to check.
pub async fn await_planning_admitted(
    state: &SharedState,
    stall_timeout: Duration,
) -> crate::Result<()> {
    let ok = admitted_with_progress(
        &state.authorization_fence,
        || sole_voter_term(state),
        state.node_id,
        stall_timeout,
        ADMISSION_POLL_INTERVAL,
        || sample_progress(state),
    )
    .await;
    if ok {
        return Ok(());
    }
    let last_attempt = state.authorization_fence.holder().last_attempt();
    let seq_diag = sequencer_diagnostic(state);
    Err(crate::Error::AuthorizationStateBehind {
        detail: format!(
            "no authorization lease was granted after {stall_timeout:?} without progress; \
             last renewal: {last_attempt}{seq_diag}; check peer quorum, Raft log replay, and \
             Calvin scheduler catch-up for the lagging group"
        ),
    })
}

/// Snapshot of monotonic progress marks per group: reported coverage from the
/// last withheld renewal plus local applied indexes for the metadata and
/// sequencer groups.
fn sample_progress(state: &SharedState) -> BTreeMap<u64, u64> {
    let mut marks = BTreeMap::new();
    let meta_applied = state
        .applied_index_watcher(METADATA_GROUP_ID)
        .current()
        .max(
            state
                .raft_group_status(METADATA_GROUP_ID)
                .map_or(0, |s| s.last_applied),
        );
    marks.insert(METADATA_GROUP_ID, meta_applied);
    let seq_applied = state
        .applied_index_watcher(SEQUENCER_GROUP_ID)
        .current()
        .max(
            state
                .raft_group_status(SEQUENCER_GROUP_ID)
                .map_or(0, |s| s.last_applied),
        );
    marks.insert(SEQUENCER_GROUP_ID, seq_applied);
    if let RenewAttempt::Withheld { coverage, .. } =
        state.authorization_fence.holder().last_attempt()
    {
        for report in coverage {
            if report.through != u64::MAX {
                let entry = marks.entry(report.group_id).or_insert(0);
                *entry = (*entry).max(report.through);
            }
        }
    }
    marks
}

/// Extra diagnostic suffix naming the sequencer applied index and any
/// unsettled Calvin completion ack.
fn sequencer_diagnostic(state: &SharedState) -> String {
    let Some(status) = state.raft_group_status(SEQUENCER_GROUP_ID) else {
        return String::new();
    };
    let watcher_applied = state.applied_index_watcher(SEQUENCER_GROUP_ID).current();
    let head = state.authorization_fence.calvin_acks().unsettled_head();
    match head {
        Some(ack) => format!(
            "; sequencer applied={watcher_applied}/{} commit={} unsettled_ack=({ack})",
            status.last_applied, status.commit_index
        ),
        None => format!(
            "; sequencer applied={watcher_applied}/{} commit={} unsettled_ack=none",
            status.last_applied, status.commit_index
        ),
    }
}

/// Wait until planning is admitted or `stall_timeout` passes with no group in
/// `sample` advancing past its highest previously observed mark.
pub(crate) async fn admitted_with_progress(
    fence: &AuthorizationFence,
    sole_voter_term: impl Fn() -> Option<u64>,
    node_id: u64,
    stall_timeout: Duration,
    poll_interval: Duration,
    sample: impl Fn() -> BTreeMap<u64, u64>,
) -> bool {
    let admitted =
        || lease_status_of(fence, &sole_voter_term, node_id, Instant::now()).admits_planning();
    if admitted() {
        return true;
    }
    let mut best: BTreeMap<u64, u64> = sample();
    let mut last_progress = tokio::time::Instant::now();
    // Subscribed before the next check, so no round between the two is missed.
    let mut rounds = fence.holder().subscribe_rounds();
    loop {
        if admitted() {
            return true;
        }
        let now = tokio::time::Instant::now();
        let current = sample();
        let mut progressed = false;
        for (group_id, mark) in current {
            let entry = best.entry(group_id).or_insert(mark);
            if mark > *entry {
                *entry = mark;
                progressed = true;
            }
        }
        if progressed {
            last_progress = now;
        }
        let deadline = last_progress + stall_timeout;
        if now >= deadline {
            return false;
        }
        let wake = (now + poll_interval).min(deadline);
        tokio::select! {
            changed = rounds.changed() => {
                if changed.is_err() {
                    tokio::time::sleep_until(wake).await;
                }
            }
            _ = tokio::time::sleep_until(wake) => {}
        }
    }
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
