// SPDX-License-Identifier: BUSL-1.1

//! The backup cut markers each Calvin scheduler on this node passed.
//!
//! A scheduler passes a marker once every transaction delivered to it before
//! the marker finished. A backup's cut proposes a marker carrying its
//! watermark and waits here until every scheduler this node runs passed it.
//!
//! The sequencer state machine also records each marker's epoch instant
//! here: the highest epoch instant applied before the marker. Every epoch
//! before the marker has an instant at or below it, and every later epoch a
//! higher one. A graph read cut reads edge versions at or below that instant
//! once every scheduler passed the marker.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::Notify;

use super::SharedState;

/// The most recent markers kept. The lowest watermark is dropped first.
const MAX_RECENT_MARKERS: usize = 1024;

/// Low bits of a minted marker that carry the minting node's id.
const MARKER_NODE_BITS: u32 = 8;

/// What this node knows of one recent marker.
#[derive(Debug, Default)]
struct RecentMarker {
    /// The epoch instant (ms) applied before the marker, `Some(None)` when
    /// no epoch applied, `None` until the marker applied here. The first
    /// marker applied with a watermark keeps its instant: a copy proposed
    /// again applies later in the log.
    instant: Option<Option<i64>>,
    /// The sequencer log index of the first copy of the marker applied here,
    /// `None` until one applied.
    index: Option<u64>,
    /// The vShards whose scheduler passed exactly this marker.
    passed: BTreeSet<u32>,
}

/// The local schedulers a cut waits on, and what this node knows of each
/// recent marker, by watermark.
#[derive(Debug, Default)]
pub struct CalvinCuts {
    registered: Mutex<BTreeSet<u32>>,
    recent: Mutex<BTreeMap<u64, RecentMarker>>,
    changed: Notify,
    /// The wall-clock slot of the last marker this node minted.
    last_marker_slot: AtomicU64,
}

/// The sequencer hook that records every cut marker's epoch instant in
/// `shared`'s [`CalvinCuts`].
pub fn cut_instant_hook(shared: Weak<SharedState>) -> nodedb_cluster::calvin::CutInstantHook {
    Arc::new(move |hlc, index, instant| {
        if let Some(shared) = shared.upgrade() {
            shared.calvin.cuts.note_instant(hlc, index, instant);
        }
    })
}

impl CalvinCuts {
    /// A fresh marker watermark: the lowest value at or above `wall_ns` that
    /// carries the low bits of `node_id` and lies in a 256 ns slot above
    /// every marker this node minted. Markers of one node rise strictly, so a
    /// clock that repeats its wall time never mints one value twice. A marker
    /// stays a wall time, so the floor a scheduler raises from it lies at the
    /// clock. Every write stamped at or below `wall_ns` lies at or below the
    /// marker. The slot saturates at the top of the range: there a marker can
    /// repeat and fall below `wall_ns`.
    pub fn mint_marker(&self, wall_ns: u64, node_id: u64) -> u64 {
        let node = node_id & ((1 << MARKER_NODE_BITS) - 1);
        let top_slot = u64::MAX >> MARKER_NODE_BITS;
        let base = wall_ns >> MARKER_NODE_BITS;
        // The node bits sit below the wall's low bits: the next slot holds
        // the lowest marker at or above the wall.
        let wanted = if ((base << MARKER_NODE_BITS) | node) < wall_ns {
            base.saturating_add(1)
        } else {
            base
        };
        let mut last = self.last_marker_slot.load(Ordering::Relaxed);
        loop {
            let slot = wanted.max(last.saturating_add(1)).min(top_slot);
            match self.last_marker_slot.compare_exchange_weak(
                last,
                slot,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return (slot << MARKER_NODE_BITS) | node,
                Err(seen) => last = seen,
            }
        }
    }

    /// Record the log index and the epoch instant of the marker `hlc`,
    /// unless a marker with that watermark applied first.
    pub fn note_instant(&self, hlc: u64, index: u64, instant: Option<i64>) {
        self.with_recent(hlc, |marker| {
            marker.instant.get_or_insert(instant);
            marker.index.get_or_insert(index);
        });
        self.changed.notify_waiters();
    }

    /// Wait until the marker `hlc` applied here and the scheduler of every
    /// vShard in `vshards` that runs here passed it, or `deadline`. Returns
    /// the sequencer log index of the marker's first applied copy, or `None`
    /// at the deadline.
    ///
    /// Every input sequenced below that index reached each of those
    /// schedulers before the marker, so each finished it: installed it, or
    /// dropped it under an abort verdict.
    pub async fn await_vshards_passed(
        &self,
        hlc: u64,
        vshards: &BTreeSet<u32>,
        deadline: tokio::time::Instant,
    ) -> Option<u64> {
        loop {
            // Registered before the check, so a change between the check
            // and the wait still wakes it.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(index) = self.passed_index(hlc, vshards) {
                return Some(index);
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return None;
            }
        }
    }

    /// The marker `hlc`'s first applied index once the scheduler of every
    /// vShard in `vshards` that runs here passed it.
    fn passed_index(&self, hlc: u64, vshards: &BTreeSet<u32>) -> Option<u64> {
        let registered = self.registered.lock().unwrap_or_else(|p| p.into_inner());
        let recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        let marker = recent.get(&hlc)?;
        let index = marker.index?;
        vshards
            .iter()
            .filter(|vshard_id| registered.contains(vshard_id))
            .all(|vshard_id| marker.passed.contains(vshard_id))
            .then_some(index)
    }

    /// Apply `update` to the recent marker `hlc`, keeping the most recent
    /// markers only.
    fn with_recent(&self, hlc: u64, update: impl FnOnce(&mut RecentMarker)) {
        let mut recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        update(recent.entry(hlc).or_default());
        while recent.len() > MAX_RECENT_MARKERS {
            recent.pop_first();
        }
    }

    /// The epoch instant of the marker `hlc`, once it applied here.
    pub fn instant(&self, hlc: u64) -> Option<Option<i64>> {
        self.recent
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&hlc)
            .and_then(|marker| marker.instant)
    }

    /// Wait until the marker `hlc` applied here and every scheduler passed
    /// exactly it, or `deadline`. Returns the marker's epoch instant, or
    /// `None` at the deadline.
    pub async fn await_instant(
        &self,
        hlc: u64,
        deadline: tokio::time::Instant,
    ) -> Option<Option<i64>> {
        loop {
            // Registered before the check, so a change between the check
            // and the wait still wakes it.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(instant) = self.instant(hlc)
                && self.all_passed(hlc)
            {
                return Some(instant);
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return None;
            }
        }
    }

    /// Register the scheduler of `vshard_id`. A cut waits on it from now on.
    pub fn register(&self, vshard_id: u32) {
        self.registered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(vshard_id);
    }

    /// Stop waiting on the scheduler of `vshard_id`: this node left the
    /// vShard's group and its scheduler stopped. The vShard's state lives on
    /// the nodes that host it, and their cuts cover it.
    pub fn unregister(&self, vshard_id: u32) {
        self.registered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&vshard_id);
        self.changed.notify_waiters();
    }

    /// Record that the scheduler of `vshard_id` passed the marker `hlc`.
    pub fn note_passed(&self, vshard_id: u32, hlc: u64) {
        self.with_recent(hlc, |marker| {
            marker.passed.insert(vshard_id);
        });
        self.changed.notify_waiters();
    }

    /// Whether any scheduler runs on this node.
    pub fn is_empty(&self) -> bool {
        self.registered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// Whether every registered scheduler passed exactly the marker `hlc`.
    /// The same answer as `lagging(hlc).is_empty()`, with no allocation, and
    /// a size check first: fewer passes than schedulers means some lag.
    fn all_passed(&self, hlc: u64) -> bool {
        let registered = self.registered.lock().unwrap_or_else(|p| p.into_inner());
        let recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        match recent.get(&hlc).map(|marker| &marker.passed) {
            Some(passed) => passed.len() >= registered.len() && registered.is_subset(passed),
            None => registered.is_empty(),
        }
    }

    /// The registered vShards whose scheduler has not passed exactly the
    /// marker `hlc`. A different marker passing says nothing of this one:
    /// two cuts can place their markers in either log order.
    pub fn lagging(&self, hlc: u64) -> Vec<u32> {
        let registered: Vec<u32> = self
            .registered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .copied()
            .collect();
        let recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        let passed = recent.get(&hlc).map(|marker| &marker.passed);
        registered
            .into_iter()
            .filter(|vshard_id| passed.is_none_or(|passed| !passed.contains(vshard_id)))
            .collect()
    }

    /// The vShards of `vshards` whose scheduler runs here and has not passed
    /// exactly the marker `hlc`. A vShard with no scheduler here never lags.
    pub fn lagging_among(&self, hlc: u64, vshards: &[u32]) -> Vec<u32> {
        let registered = self.registered.lock().unwrap_or_else(|p| p.into_inner());
        let recent = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        let passed = recent.get(&hlc).map(|marker| &marker.passed);
        vshards
            .iter()
            .copied()
            .filter(|vshard_id| registered.contains(vshard_id))
            .filter(|vshard_id| passed.is_none_or(|passed| !passed.contains(vshard_id)))
            .collect()
    }

    /// Wait until every scheduler passed the marker `hlc`, or `deadline`.
    /// Returns the vShards still lagging, empty once every one passed.
    pub async fn await_passed(&self, hlc: u64, deadline: tokio::time::Instant) -> Vec<u32> {
        loop {
            // Registered before the check, so a pass between the check and
            // the wait still wakes it.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.all_passed(hlc) {
                return Vec::new();
            }
            if tokio::time::timeout_at(deadline, changed).await.is_err() {
                return self.lagging(hlc);
            }
        }
    }
}

#[cfg(test)]
#[path = "calvin_cuts_tests.rs"]
mod tests;
