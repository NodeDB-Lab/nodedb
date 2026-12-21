// SPDX-License-Identifier: BUSL-1.1

//! The storage round: merge this node's share with every peer's into the
//! cluster total, and publish it.
//!
//! A round runs after each local sample. It asks every peer that can lead a
//! group, keeps each answer as that peer's last report, and drops a report
//! three sample periods old or from a peer that left the topology. Each Raft
//! group then counts once, from the report with the highest term.
//!
//! Totals publish once a complete round runs: a fresh local share and a
//! report from every active peer. From then on every round publishes, so a
//! peer that stops answering ages out of the total.

use std::time::{Duration, Instant};

use crate::control::state::SharedState;

use super::aggregate::{PeerReports, cluster_totals, is_fresh};
use super::peers::{Membership, fetch_peer_shares, membership};
use super::publish::publish_cluster_totals;
use super::shares::{StorageShare, TenantTotals};

/// The longest a round waits for one peer.
const PEER_TIMEOUT: Duration = Duration::from_secs(5);

/// A report counts for this many sample periods after its sample.
const REPORT_TTL_PERIODS: u32 = 3;

/// The peers `membership` asks.
fn asked(membership: &Membership) -> &[u64] {
    match membership {
        Membership::Peers { asked, .. } => asked,
        Membership::Alone | Membership::Unknown => &[],
    }
}

/// The merged result of one round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoundOutcome {
    pub totals: TenantTotals,
    /// Whether the local share and every active peer's report counted.
    pub complete: bool,
}

/// The aggregator a storage loop owns across rounds.
#[derive(Debug)]
pub struct StorageAggregator {
    period: Duration,
    peers: PeerReports,
}

impl StorageAggregator {
    /// An aggregator for rounds every `period`.
    pub fn new(period: Duration) -> Self {
        Self {
            period,
            peers: PeerReports::default(),
        }
    }

    /// How old a report can be and still count.
    fn ttl(&self) -> Duration {
        self.period.saturating_mul(REPORT_TTL_PERIODS)
    }

    /// The wait for one peer: [`PEER_TIMEOUT`], or one period when shorter.
    fn peer_timeout(&self) -> Duration {
        PEER_TIMEOUT.min(self.period)
    }

    /// Run one round against `state` and publish its totals. No lock is held
    /// across the peer requests.
    pub async fn run_round(&mut self, state: &SharedState) {
        let membership = membership(state);
        let answers = fetch_peer_shares(state, asked(&membership), self.peer_timeout()).await;
        let local = state.storage_shares.latest();
        let outcome = self.merge(&membership, answers, local.as_deref(), Instant::now());
        if outcome.complete || state.cluster_storage_totals.has_total() {
            publish_cluster_totals(state, outcome.totals, outcome.complete);
        }
    }

    /// Fold `answers` into the held reports and merge them with `local`.
    fn merge(
        &mut self,
        membership: &Membership,
        answers: Vec<(u64, crate::Result<Option<StorageShare>>)>,
        local: Option<&StorageShare>,
        now: Instant,
    ) -> RoundOutcome {
        for (peer, answer) in answers {
            match answer {
                Ok(Some(share)) => self.peers.record(peer, share),
                Ok(None) => tracing::debug!(peer, "storage share: the peer has not sampled yet"),
                Err(error) => {
                    crate::diag::storage_share_peer_skipped(peer, &error);
                    tracing::warn!(peer, %error, "storage share: the round skips a peer");
                }
            }
        }
        let ttl = self.ttl();
        self.peers.retain(asked(membership), now, ttl);

        let local = local.filter(|share| is_fresh(share, now, ttl));
        let peers_reported = match membership {
            Membership::Alone => true,
            Membership::Peers { required, .. } => {
                required.iter().all(|peer| self.peers.holds(*peer))
            }
            Membership::Unknown => false,
        };
        RoundOutcome {
            totals: cluster_totals(local.into_iter().chain(self.peers.shares())),
            complete: local.is_some() && peers_reported,
        }
    }
}

#[cfg(test)]
#[path = "aggregator_tests.rs"]
mod tests;
