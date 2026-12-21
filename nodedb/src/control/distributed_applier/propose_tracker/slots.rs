// SPDX-License-Identifier: BUSL-1.1

//! Propose waiters and early results, keyed by `(group_id, log_index)`.
//!
//! A proposer registers its waiter after the proposal returns its log index.
//! The apply loop can finish the entry first, so a result with no waiter is
//! stored for the `register` that follows. Most stored results are never
//! claimed: a follower applies entries proposed on other nodes. Stored
//! results are therefore bounded by the waiter window and by count, and the
//! oldest are evicted.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::applied_write::ProposeResult;

/// Results stored before their waiter registered, kept at most this many.
pub(super) const MAX_STORED_RESULTS: usize = 1 << 16;

/// A pending waiter, or a result that arrived before its waiter.
enum Slot {
    /// `expected_key` is the proposer's idempotency key. `0` accepts any key.
    Waiting {
        tx: oneshot::Sender<ProposeResult>,
        expected_key: u64,
    },
    /// Stored at `at`. Evicted once older than the waiter window.
    Completed { result: ProposeResult, at: Instant },
}

/// The committed proposal keys a snapshot install covered in one group.
struct Covered {
    through: u64,
    /// Empty once the install is older than the waiter window.
    keys: HashSet<u64>,
    /// Lowest index the keys are complete from. Below it a missing key
    /// proves nothing. [`KEYS_EXPIRED`] once the keys are cleared.
    complete_from: u64,
    at: Instant,
}

/// `Covered::complete_from` of an install whose keys expired: no index is
/// complete, so every covered waiter gets an unknown outcome.
const KEYS_EXPIRED: u64 = u64::MAX;

/// Every waiter and stored result, plus what an install covered.
pub(super) struct WaiterSlots {
    slots: HashMap<(u64, u64), Slot>,
    /// Stored results in store order, for eviction by age and count.
    stored: VecDeque<(Instant, (u64, u64))>,
    /// Entries the apply loop sent toward a core and has not concluded. Their
    /// own `complete` answers their waiters, so an install never does.
    dispatched: HashSet<(u64, u64)>,
    covered: HashMap<u64, Covered>,
    window: Duration,
}

/// Whether the entry that committed carries a different proposal than the
/// waiter reserved. `0` on either side means no key to compare.
fn key_mismatch(applied_key: u64, expected_key: u64) -> bool {
    applied_key != 0 && expected_key != 0 && applied_key != expected_key
}

fn retryable_leader_change(group_id: u64, log_index: u64) -> ProposeResult {
    Err(crate::Error::RetryableLeaderChange {
        group_id,
        log_index,
    })
}

fn proposal_outcome_unknown(group_id: u64, log_index: u64) -> ProposeResult {
    Err(crate::Error::ProposalOutcomeUnknown {
        group_id,
        log_index,
    })
}

fn committed_result_unavailable(group_id: u64, log_index: u64) -> ProposeResult {
    Err(crate::Error::CommittedResultUnavailable {
        group_id,
        log_index,
    })
}

impl WaiterSlots {
    pub fn new(window: Duration) -> Self {
        Self {
            slots: HashMap::new(),
            stored: VecDeque::new(),
            dispatched: HashSet::new(),
            covered: HashMap::new(),
            window,
        }
    }

    pub fn set_window(&mut self, window: Duration) {
        self.window = window;
    }

    /// Number of stored results not yet claimed.
    #[cfg(test)]
    pub fn stored_len(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| matches!(slot, Slot::Completed { .. }))
            .count()
    }

    /// The answer for a waiter at a covered index. A key the snapshot carried
    /// committed. A missing key means overwritten only at an index the keys
    /// are complete from; below it the outcome is unknown. A waiter with no
    /// key cannot be matched and is told it committed.
    fn covered_outcome(&self, group_id: u64, log_index: u64, expected_key: u64) -> ProposeResult {
        let Some(covered) = self.covered.get(&group_id) else {
            return proposal_outcome_unknown(group_id, log_index);
        };
        if covered.keys.contains(&expected_key) {
            return committed_result_unavailable(group_id, log_index);
        }
        if log_index < covered.complete_from {
            return proposal_outcome_unknown(group_id, log_index);
        }
        if expected_key == 0 {
            committed_result_unavailable(group_id, log_index)
        } else {
            retryable_leader_change(group_id, log_index)
        }
    }

    /// Clear the keys of every install older than the waiter window. Every
    /// waiter the keys can answer has passed its deadline, so holding them
    /// serves nobody. A later waiter in the covered range gets an unknown
    /// outcome, the safe answer once the keys are gone.
    fn expire_covered(&mut self, now: Instant) {
        let window = self.window;
        for covered in self.covered.values_mut() {
            if covered.complete_from != KEYS_EXPIRED
                && now.saturating_duration_since(covered.at) > window
            {
                covered.keys = HashSet::new();
                covered.complete_from = KEYS_EXPIRED;
            }
        }
    }

    fn is_covered(&self, group_id: u64, log_index: u64) -> bool {
        self.covered
            .get(&group_id)
            .is_some_and(|covered| log_index <= covered.through)
            && !self.dispatched.contains(&(group_id, log_index))
    }

    pub fn register(
        &mut self,
        group_id: u64,
        log_index: u64,
        expected_key: u64,
        tx: oneshot::Sender<ProposeResult>,
        now: Instant,
    ) {
        self.expire_covered(now);
        let key = (group_id, log_index);
        if !self.slots.contains_key(&key) && self.is_covered(group_id, log_index) {
            // No apply on this node will complete a covered entry.
            let _ = tx.send(self.covered_outcome(group_id, log_index, expected_key));
            return;
        }
        match self.slots.entry(key) {
            Entry::Vacant(e) => {
                e.insert(Slot::Waiting { tx, expected_key });
            }
            Entry::Occupied(mut e) => match e.get() {
                Slot::Completed { .. } => {
                    if let Slot::Completed { result, .. } = e.remove() {
                        let _ = tx.send(result);
                    }
                }
                Slot::Waiting { .. } => {
                    // A second register for one index. The older receiver
                    // sees its channel close.
                    e.insert(Slot::Waiting { tx, expected_key });
                }
            },
        }
    }

    pub fn abandon(&mut self, group_id: u64, log_index: u64) {
        if let Entry::Occupied(e) = self.slots.entry((group_id, log_index))
            && matches!(e.get(), Slot::Waiting { .. })
        {
            e.remove();
        }
    }

    /// Answer the waiter at `(group_id, log_index)` with `result`, or store
    /// the result for a `register` still to come. Returns whether a waiter
    /// was answered.
    pub fn complete(
        &mut self,
        group_id: u64,
        log_index: u64,
        applied_key: u64,
        result: ProposeResult,
        now: Instant,
    ) -> bool {
        let key = (group_id, log_index);
        match self.slots.entry(key) {
            Entry::Vacant(e) => {
                e.insert(Slot::Completed { result, at: now });
                self.stored.push_back((now, key));
                self.evict(now);
                false
            }
            Entry::Occupied(mut e) => match e.get() {
                Slot::Waiting { expected_key, .. } => {
                    let final_result = if key_mismatch(applied_key, *expected_key) {
                        tracing::warn!(
                            group_id,
                            log_index,
                            applied_key,
                            expected_key = *expected_key,
                            "raft entry at proposer's index was overwritten by \
                             a different proposal (idempotency_key mismatch); \
                             surfacing RetryableLeaderChange"
                        );
                        retryable_leader_change(group_id, log_index)
                    } else {
                        result
                    };
                    if let Slot::Waiting { tx, .. } = e.remove() {
                        let _ = tx.send(final_result);
                        return true;
                    }
                    false
                }
                Slot::Completed { .. } => {
                    // A second completion of one index: the latest wins and
                    // keeps the original store time.
                    if let Slot::Completed { at, .. } = e.get() {
                        let at = *at;
                        e.insert(Slot::Completed { result, at });
                    }
                    false
                }
            },
        }
    }

    /// Drop stored results older than the waiter window, then the oldest past
    /// the count bound. A waiter cannot register for them anymore. Install
    /// keys older than the window go too.
    fn evict(&mut self, now: Instant) {
        self.expire_covered(now);
        while let Some(&(at, key)) = self.stored.front() {
            let expired = now.saturating_duration_since(at) > self.window;
            if !expired && self.stored.len() <= MAX_STORED_RESULTS {
                break;
            }
            self.stored.pop_front();
            // Only the result this record names: a claimed slot or a newer
            // store at the same index stays.
            if let Entry::Occupied(e) = self.slots.entry(key)
                && matches!(e.get(), Slot::Completed { at: stored, .. } if *stored == at)
            {
                e.remove();
            }
        }
    }

    pub fn note_dispatched(&mut self, group_id: u64, log_index: u64) {
        self.dispatched.insert((group_id, log_index));
    }

    pub fn note_concluded(&mut self, group_id: u64, log_index: u64) {
        self.dispatched.remove(&(group_id, log_index));
    }

    /// Answer every waiter of `group_id` at or below `through` whose entry
    /// the apply loop has not dispatched, by its key against `keys`, which
    /// are complete from `complete_from`. Later registrations at or below
    /// `through` are answered the same way.
    pub fn resolve_covered(
        &mut self,
        group_id: u64,
        through: u64,
        keys: HashSet<u64>,
        complete_from: u64,
        now: Instant,
    ) {
        let window = self.window;
        match self.covered.entry(group_id) {
            Entry::Vacant(e) => {
                e.insert(Covered {
                    through,
                    keys,
                    complete_from,
                    at: now,
                });
            }
            Entry::Occupied(mut e) => {
                let covered = e.get_mut();
                // Keys of an install past the window serve no waiter.
                if now.saturating_duration_since(covered.at) > window {
                    covered.keys = keys;
                    covered.complete_from = complete_from;
                } else {
                    covered.keys.extend(keys);
                    // A gap in either install stays a gap.
                    covered.complete_from = covered.complete_from.max(complete_from);
                }
                covered.through = covered.through.max(through);
                covered.at = now;
            }
        }
        let answer: Vec<(u64, u64)> = self
            .slots
            .iter()
            .filter(|((gid, index), slot)| {
                *gid == group_id
                    && *index <= through
                    && matches!(slot, Slot::Waiting { .. })
                    && !self.dispatched.contains(&(*gid, *index))
            })
            .map(|(key, _)| *key)
            .collect();
        for (gid, index) in answer {
            if let Some(Slot::Waiting { tx, expected_key }) = self.slots.remove(&(gid, index)) {
                let _ = tx.send(self.covered_outcome(gid, index, expected_key));
            }
        }
    }

    /// Answer the waiter of an entry the apply loop skipped as covered. The
    /// entry's own key is known here. Stores nothing when no waiter exists.
    pub fn complete_covered(&mut self, group_id: u64, log_index: u64, applied_key: u64) -> bool {
        let Entry::Occupied(e) = self.slots.entry((group_id, log_index)) else {
            return false;
        };
        let Slot::Waiting { expected_key, .. } = e.get() else {
            return false;
        };
        let result = if key_mismatch(applied_key, *expected_key) {
            retryable_leader_change(group_id, log_index)
        } else {
            committed_result_unavailable(group_id, log_index)
        };
        if let Slot::Waiting { tx, .. } = e.remove() {
            let _ = tx.send(result);
            return true;
        }
        false
    }
}

#[cfg(test)]
#[path = "slots_tests.rs"]
mod tests;
