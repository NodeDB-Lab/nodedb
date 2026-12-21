// SPDX-License-Identifier: BUSL-1.1

//! Merge node shares into cluster totals.
//!
//! Each Raft group's bytes come from one share. A leadership move can put a
//! group in two shares, the old leader's and the new one's. The share with
//! the higher term wins, and a tie takes the newer sample. A group no share
//! names counts zero until its new leader samples.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use super::shares::{StorageShare, TenantTotals, add_totals};

/// The last share of every peer, until it ages out or the peer leaves.
#[derive(Debug, Default)]
pub struct PeerReports {
    reports: HashMap<u64, StorageShare>,
}

impl PeerReports {
    /// Keep `share` as the last report of `node_id`.
    pub fn record(&mut self, node_id: u64, share: StorageShare) {
        self.reports.insert(node_id, share);
    }

    /// Drop every report of a peer outside `members` (a short list), and every report whose
    /// sample is older than `ttl` at `now`.
    pub fn retain(&mut self, members: &[u64], now: Instant, ttl: Duration) {
        self.reports
            .retain(|node_id, share| members.contains(node_id) && is_fresh(share, now, ttl));
    }

    /// Whether a report of `node_id` is held.
    pub fn holds(&self, node_id: u64) -> bool {
        self.reports.contains_key(&node_id)
    }

    /// Every held share.
    pub fn shares(&self) -> impl Iterator<Item = &StorageShare> {
        self.reports.values()
    }
}

/// Whether the sample of `share` is at most `ttl` old at `now`.
pub fn is_fresh(share: &StorageShare, now: Instant, ttl: Duration) -> bool {
    now.saturating_duration_since(share.sampled_at) <= ttl
}

/// The cluster totals of `shares`: per group, the share with the highest
/// term, then the newest sample.
pub fn cluster_totals<'a>(shares: impl IntoIterator<Item = &'a StorageShare>) -> TenantTotals {
    let mut chosen: HashMap<u64, (u64, Instant, &'a TenantTotals)> = HashMap::new();
    for share in shares {
        for (group_id, group) in &share.groups {
            let candidate = (group.term, share.sampled_at, &group.totals);
            let outranked = chosen.get(group_id).is_some_and(|(term, sampled_at, _)| {
                (*term, *sampled_at) >= (group.term, share.sampled_at)
            });
            if !outranked {
                chosen.insert(*group_id, candidate);
            }
        }
    }
    let mut out = TenantTotals::new();
    for (_, _, totals) in chosen.values() {
        add_totals(&mut out, totals);
    }
    out
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
