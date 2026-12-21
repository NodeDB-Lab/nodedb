// SPDX-License-Identifier: BUSL-1.1

//! The metadata leader's lease table.
//!
//! One table exists per leadership term. It records, for each node that
//! renewed with this leader, when its lease ends and what its last report
//! covered. It also records the floors: per group, the highest index of any
//! authorization change a barrier registered. A lease is granted only to a
//! report that covers every floor.
//!
//! A barrier releases once, for every target, each node holding an unexpired
//! lease reported coverage of it. Leases granted by an earlier leader are not
//! in the table. They end within one lease duration of this leader taking
//! over, so a barrier also waits until then.
//!
//! A leader that is the only voter of the metadata group can pin its own
//! lease. A pinned lease has no expiry: every barrier waits for the pinned
//! node's coverage, however late its renewal runs. The caller reports on
//! every renewal and barrier whether the leader is still the only voter. The
//! first report that it is not removes the pin.
//!
//! The table is pure: callers pass the clock, so every rule is testable.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nodedb_cluster::GroupCoverage;

/// What a node's last renewal reported and when its lease ends.
#[derive(Debug, Default)]
struct HolderRecord {
    /// End of the lease this leader granted, if any.
    expires_at: Option<Instant>,
    /// Coverage by group, from the last renewal.
    coverage: HashMap<u64, u64>,
}

impl HolderRecord {
    fn covers(&self, group_id: u64, index: u64) -> bool {
        self.coverage
            .get(&group_id)
            .is_some_and(|through| *through >= index)
    }
}

/// The answer to a renewal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenewDecision {
    Granted,
    Withheld,
}

/// Where a barrier stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierState {
    /// No node can plan against state older than the targets.
    Released,
    /// Waiting for a report or an expiry. Nothing changes on its own before
    /// `until`, except a renewal. `until` is `None` while the pinned holder
    /// has not covered the targets: only its renewal, or the end of the pin,
    /// can release the barrier then.
    Waiting { until: Option<Instant> },
    /// The floors of this term are not loaded yet.
    NotReady,
}

/// The lease table of one leadership term.
#[derive(Debug)]
pub struct LeaseTable {
    term: u64,
    leader_since: Instant,
    floors_ready: bool,
    floors: HashMap<u64, u64>,
    holders: HashMap<u64, HolderRecord>,
    /// The holder whose lease has no expiry while the leader stays the only
    /// voter of the metadata group.
    pinned: Option<u64>,
}

impl LeaseTable {
    /// A table for `term`, whose leadership this node observed at `now`.
    pub fn new(term: u64, now: Instant) -> Self {
        Self {
            term,
            leader_since: now,
            floors_ready: false,
            floors: HashMap::new(),
            holders: HashMap::new(),
            pinned: None,
        }
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    pub fn floors_ready(&self) -> bool {
        self.floors_ready
    }

    /// Load the floors this term starts from: an index per group at or above
    /// every change acknowledged before the term.
    pub fn load_floors(&mut self, floors: &[GroupCoverage]) {
        self.raise_floors(floors);
        self.floors_ready = true;
    }

    /// Raise the floors to cover `targets`.
    pub fn raise_floors(&mut self, targets: &[GroupCoverage]) {
        for target in targets {
            let floor = self.floors.entry(target.group_id).or_insert(0);
            *floor = (*floor).max(target.through);
        }
    }

    /// Record a renewal from `node_id` and decide on its lease.
    pub fn renew(
        &mut self,
        node_id: u64,
        coverage: &[GroupCoverage],
        now: Instant,
        lease: Duration,
    ) -> RenewDecision {
        let record = self.holders.entry(node_id).or_default();
        record.coverage.clear();
        record.coverage.extend(
            coverage
                .iter()
                .map(|report| (report.group_id, report.through)),
        );
        let covered = self
            .floors
            .iter()
            .all(|(group_id, floor)| record.covers(*group_id, *floor));
        if !self.floors_ready || !covered {
            return RenewDecision::Withheld;
        }
        record.expires_at = Some(now + lease);
        RenewDecision::Granted
    }

    /// Record whether the leader is still the only voter of the metadata
    /// group. A leader that is not removes the pin.
    pub fn observe_sole_voter(&mut self, sole_voter: bool) {
        if !sole_voter {
            self.pinned = None;
        }
    }

    /// Pin the lease of `node_id`, which a renewal just granted while the
    /// leader was the only voter.
    pub fn pin(&mut self, node_id: u64) {
        self.pinned = Some(node_id);
    }

    /// Whether the lease of `node_id` is pinned.
    pub fn is_pinned(&self, node_id: u64) -> bool {
        self.pinned == Some(node_id)
    }

    /// Whether `node_id`'s latest recorded renewal covers every target.
    pub fn holder_covers(&self, node_id: u64, targets: &[GroupCoverage]) -> bool {
        self.holders.get(&node_id).is_some_and(|record| {
            targets
                .iter()
                .all(|target| record.covers(target.group_id, target.through))
        })
    }

    /// Every group whose floor `coverage` does not reach, as
    /// `(group_id, floor, reported)`. `reported` is `None` for a group the
    /// report omits.
    pub fn shortfall(&self, coverage: &[GroupCoverage]) -> Vec<(u64, u64, Option<u64>)> {
        let mut short: Vec<(u64, u64, Option<u64>)> = self
            .floors
            .iter()
            .filter_map(|(group_id, floor)| {
                let reported = coverage
                    .iter()
                    .find(|report| report.group_id == *group_id)
                    .map(|report| report.through);
                (reported.is_none_or(|through| through < *floor))
                    .then_some((*group_id, *floor, reported))
            })
            .collect();
        short.sort_unstable();
        short
    }

    /// Where a barrier on `targets` stands at `now`.
    pub fn barrier(
        &self,
        targets: &[GroupCoverage],
        now: Instant,
        lease: Duration,
    ) -> BarrierState {
        if !self.floors_ready {
            return BarrierState::NotReady;
        }
        let mut until: Option<Instant> = None;
        let mut wait_for = |instant: Instant| {
            until = Some(until.map_or(instant, |current: Instant| current.min(instant)));
        };
        let mut wait_for_pinned = false;
        let earlier_leases_end = self.leader_since + lease;
        if now < earlier_leases_end {
            wait_for(earlier_leases_end);
        }
        for (node_id, record) in &self.holders {
            let pinned = self.pinned == Some(*node_id);
            let live_until = record.expires_at.filter(|end| *end > now);
            if !pinned && live_until.is_none() {
                continue;
            }
            let covered = targets
                .iter()
                .all(|target| record.covers(target.group_id, target.through));
            if covered {
                continue;
            }
            match live_until {
                Some(expires_at) if !pinned => wait_for(expires_at),
                _ => wait_for_pinned = true,
            }
        }
        if wait_for_pinned {
            return BarrierState::Waiting { until: None };
        }
        match until {
            Some(until) => BarrierState::Waiting { until: Some(until) },
            None => BarrierState::Released,
        }
    }
}

#[cfg(test)]
#[path = "table_tests.rs"]
mod tests;
