// SPDX-License-Identifier: BUSL-1.1

//! Typed `NotLeader` retry that runs until the statement deadline.
//!
//! When a remote dispatch returns `Error::NotLeader`, the retry helper:
//! 1. Extracts the hinted new leader and its term from the error.
//! 2. Offers them to the routing table entry for the affected group. The
//!    hint moves only when the redirect's term is above the hint's term, so
//!    a stale redirect never undoes a newer leader.
//! 3. Sleeps for the next backoff of its [`RetryPacing`].
//! 4. Re-invokes the closure.
//!
//! If the hinted leader is unknown (no hint), we still retry after sleep
//! without updating the routing table — a subsequent routing lookup will
//! re-read the table from the current routing state.
//!
//! A re-election can outlast any fixed attempt count, so retries continue
//! while the statement has time left. Every attempt shares the statement's
//! deadline. When the next backoff would reach it, one last attempt starts
//! at once, and its verdict ends the statement. A lost answer to a read then
//! ends as the deadline the last send reports. No retry starts once the
//! deadline passed. The last refusal then ends the statement: it is
//! definite, so it never becomes `DeadlineExceeded`, which means a lost
//! answer.

use std::future::Future;
use std::sync::RwLock;

use tokio::time::{Duration, Instant, sleep};
use tracing::debug;

use nodedb_cluster::RoutingTable;
use nodedb_types::config::tuning::ClusterTransportTuning;

use crate::Error;
use crate::control::server::shared::session::deadline::hop_budget_ms;

/// One dispatch attempt of a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attempt {
    /// The attempt's 0-based index.
    pub index: usize,
    /// The statement's deadline. Every attempt carries the same instant.
    pub deadline: Instant,
}

impl Attempt {
    /// The milliseconds left on the statement now, at least 1. See
    /// [`hop_budget_ms`].
    pub fn remaining_ms(&self) -> u64 {
        hop_budget_ms(self.deadline.into_std())
    }
}

/// The backoff between leader retries: doubles from `first` up to `cap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPacing {
    /// The pause before the first retry.
    pub first: Duration,
    /// The longest pause between two retries.
    pub cap: Duration,
}

impl RetryPacing {
    /// Pacing from the cluster's Raft timing.
    ///
    /// The first pause is one Raft tick. The cap is the minimum election
    /// timeout: no new leader can appear faster than that.
    pub fn from_tuning(tuning: &ClusterTransportTuning) -> Self {
        let first = Duration::from_millis(tuning.raft_tick_interval_ms.max(1));
        let cap = Duration::from_millis(tuning.effective_election_timeout_min_ms()).max(first);
        Self { first, cap }
    }

    /// The pause after `retries` retries already ran.
    fn backoff(&self, retries: u32) -> Duration {
        self.first
            .checked_mul(2u32.saturating_pow(retries))
            .map_or(self.cap, |d| d.min(self.cap))
    }
}

impl Default for RetryPacing {
    fn default() -> Self {
        Self::from_tuning(&ClusterTransportTuning::default())
    }
}

/// Execute `f`, retrying on `Error::NotLeader` and
/// `Error::RetryableLeaderChange` until `deadline`.
///
/// `f` receives the current [`Attempt`]: its index and the statement's
/// `deadline`, which every attempt shares.
///
/// On `NotLeader` with a hinted leader, the routing table is updated before
/// the next retry so the caller's routing decision changes. On non-`NotLeader`
/// errors the error is propagated immediately without retry.
pub async fn retry_not_leader<F, Fut, T>(
    routing: Option<&RwLock<RoutingTable>>,
    deadline: Instant,
    pacing: RetryPacing,
    f: F,
) -> Result<T, Error>
where
    F: Fn(Attempt) -> Fut,
    Fut: Future<Output = Result<T, Error>>,
{
    let mut attempt = 0;
    let mut last_call = false;
    loop {
        let refusal = match f(Attempt {
            index: attempt,
            deadline,
        })
        .await
        {
            Ok(v) => return Ok(v),
            Err(Error::NotLeader {
                vshard_id,
                leader_node,
                leader_term,
                ..
            }) => {
                debug!(
                    attempt,
                    vshard_id = vshard_id.as_u32(),
                    leader_node,
                    leader_term,
                    "gateway: NotLeader — will retry with new leader hint"
                );

                // Update routing table with the redirect:
                //   • `leader_node != 0` with a term → offer the leader at its
                //     term. It applies above the hint's term, and fills a hint
                //     cleared at that term.
                //   • `leader_node != 0` with term 0 → the source named an
                //     owner without a term. It fills only a hint that holds
                //     no term.
                //   • `leader_node == 0` → transport failure or no hint; clear
                //     the group leader and keep its term, so the next attempt
                //     falls back to local dispatch rather than retrying the
                //     same dead node.
                if let Some(rt) = routing
                    && let Ok(mut table) = rt.write()
                    && let Ok(group_id) = table.group_for_vshard(vshard_id.as_u32())
                {
                    if leader_node == 0 {
                        table.clear_leader(group_id);
                    } else if leader_term == 0 {
                        table.set_leader(group_id, leader_node);
                    } else {
                        table.confirm_leader(group_id, leader_node, leader_term);
                    }
                }

                Error::NotLeader {
                    vshard_id,
                    leader_node,
                    leader_addr: String::new(),
                    leader_term,
                }
            }
            Err(Error::RetryableLeaderChange {
                group_id,
                log_index,
            }) => {
                // A new leader's election no-op overwrote the entry the
                // proposer waited on. The next attempt re-proposes under the
                // new leader's term.
                debug!(
                    attempt,
                    group_id, log_index, "gateway: leader change overwrote entry — will re-propose"
                );

                Error::RetryableLeaderChange {
                    group_id,
                    log_index,
                }
            }
            Err(other) => return Err(other),
        };

        // Both refusals mean nothing applied. Once the deadline passed, or
        // the last call ran, that definite refusal ends the statement.
        let now = Instant::now();
        if last_call || now >= deadline {
            debug!(
                attempt,
                "gateway: statement deadline reached — no further retry"
            );
            return Err(refusal);
        }
        let pause = pacing.backoff(u32::try_from(attempt).unwrap_or(u32::MAX));
        if now + pause >= deadline {
            last_call = true;
        } else {
            sleep(pause).await;
        }
        attempt += 1;
    }
}

#[cfg(test)]
#[path = "retry_tests.rs"]
mod tests;
