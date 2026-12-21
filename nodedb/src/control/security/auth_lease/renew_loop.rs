// SPDX-License-Identifier: BUSL-1.1

//! The holder's renewal loop.
//!
//! Every renewal interval the node computes its confirmed coverage (see
//! [`super::coverage`]) and sends it to the metadata leader. A grant extends
//! the lease from the moment the request left. A withheld or failed renewal
//! extends nothing, so the lease lapses unless a later renewal succeeds.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_cluster::{
    AuthLeaseRenewOutcome, AuthLeaseRenewRequest, AuthLeaseRenewResponse, GroupCoverage, RaftRpc,
};

use crate::control::shutdown::ShutdownReceiver;
use crate::control::state::SharedState;

use super::coverage::confirmed_coverage;
use super::holder::RenewAttempt;
use super::leadership::{metadata_leader, send_to_leader};
use super::timing::LeaseTiming;

/// Renew this node's lease until shutdown.
pub async fn run_renew_loop(
    state: Arc<SharedState>,
    timing: LeaseTiming,
    mut shutdown: ShutdownReceiver,
) {
    let mut confirmed: Vec<GroupCoverage> = Vec::new();
    let renewal_wake = Arc::clone(state.authorization_fence.renewal_wake());
    let mut was_woken = false;
    loop {
        // Shutdown ends a renewal in flight too: a coverage read or a renew
        // RPC holds the node's state until it returns.
        let granted = tokio::select! {
            granted = renew_round(&state, timing, &mut confirmed) => granted,
            _ = shutdown.wait_cancelled() => return,
        };
        // If a wake-triggered round did not grant (coverage error, withheld,
        // or unreachable leader), back off for the full renewal interval
        // without re-entering on a concurrent wake so it cannot spin tightly.
        if was_woken && !granted {
            tokio::select! {
                _ = tokio::time::sleep(timing.renew_every) => {
                    was_woken = false;
                }
                _ = shutdown.wait_cancelled() => return,
            }
        } else {
            tokio::select! {
                _ = tokio::time::sleep(timing.renew_every) => {
                    was_woken = false;
                }
                _ = renewal_wake.notified() => {
                    was_woken = true;
                }
                _ = shutdown.wait_cancelled() => return,
            }
        }
    }
}

/// Compute this node's confirmed coverage and renew the lease with it.
/// Returns `true` when the round installed a granted lease.
async fn renew_round(
    state: &SharedState,
    timing: LeaseTiming,
    confirmed: &mut Vec<GroupCoverage>,
) -> bool {
    match confirmed_coverage(state, confirmed, timing.renew_every).await {
        Ok(coverage) => {
            *confirmed = coverage;
            renew_once(state, timing, confirmed).await
        }
        Err(error) => {
            tracing::warn!(%error, "authorization lease: coverage could not be computed");
            record(
                state,
                RenewAttempt::CoverageFailed {
                    error: error.to_string(),
                },
            );
            false
        }
    }
}

/// Record how this round ended, so a refusal to plan can name it.
fn record(state: &SharedState, attempt: RenewAttempt) {
    state.authorization_fence.holder().record_attempt(attempt);
}

/// Send one renewal and install a granted lease. Returns `true` when granted.
async fn renew_once(state: &SharedState, timing: LeaseTiming, coverage: &[GroupCoverage]) -> bool {
    let Some((leader_id, _)) = metadata_leader(state).filter(|(leader, _)| *leader != 0) else {
        record(state, RenewAttempt::NoLeader);
        return false;
    };
    let request = AuthLeaseRenewRequest {
        node_id: state.node_id,
        coverage: coverage.to_vec(),
    };
    let sent_at = Instant::now();
    let response = if leader_id == state.node_id {
        match state.authorization_fence.leader() {
            Some(service) => service.renew_lease(request).await,
            None => {
                record(state, RenewAttempt::NoLeaderService);
                return false;
            }
        }
    } else {
        match send_to_leader(
            state,
            leader_id,
            RaftRpc::AuthLeaseRenewRequest(request),
            timing.rpc_read_timeout(Duration::ZERO),
        )
        .await
        {
            Ok(RaftRpc::AuthLeaseRenewResponse(response)) => response,
            Ok(other) => {
                tracing::warn!(
                    leader_id,
                    "authorization lease: unexpected renewal reply {other:?}"
                );
                record(state, RenewAttempt::UnexpectedReply { leader_id });
                return false;
            }
            Err(error) => {
                tracing::debug!(%error, "authorization lease: renewal not delivered");
                record(
                    state,
                    RenewAttempt::NotDelivered {
                        leader_id,
                        error: error.to_string(),
                    },
                );
                return false;
            }
        }
    };
    install(state, timing, sent_at, leader_id, coverage, response)
}

fn install(
    state: &SharedState,
    timing: LeaseTiming,
    sent_at: Instant,
    leader_id: u64,
    coverage: &[GroupCoverage],
    response: AuthLeaseRenewResponse,
) -> bool {
    match response.outcome {
        AuthLeaseRenewOutcome::Granted { lease_ms } => {
            let granted = Duration::from_millis(lease_ms);
            state
                .authorization_fence
                .holder()
                .install(timing.holder_expiry(sent_at, granted));
            record(state, RenewAttempt::Granted { leader_id });
            true
        }
        AuthLeaseRenewOutcome::Withheld => {
            tracing::debug!("authorization lease: renewal withheld until coverage catches up");
            record(
                state,
                RenewAttempt::Withheld {
                    leader_id,
                    coverage: coverage.to_vec(),
                },
            );
            false
        }
        AuthLeaseRenewOutcome::NotLeader { leader_hint, term } => {
            tracing::debug!(
                ?leader_hint,
                term,
                "authorization lease: renewal reached a non-leader"
            );
            record(
                state,
                RenewAttempt::NotLeader {
                    leader_id,
                    leader_hint,
                },
            );
            false
        }
    }
}

#[cfg(test)]
#[path = "renew_loop_tests.rs"]
mod tests;
