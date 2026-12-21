// SPDX-License-Identifier: BUSL-1.1

//! Barrier events that reached a vShard before its scheduler took them.
//!
//! The data-group apply loop folds every `CalvinReadResult`,
//! `CalvinSequenceEffects` and `CalvinReadTimeout` entry into the txn's
//! stored barrier row (see [`super::barrier_store`]), then into the
//! vShard's [`VShardReadResults`]. The entry can apply before this node's scheduler granted the txn, or
//! before a scheduler for the vShard runs here at all. The events then wait
//! here. The scheduler takes a txn's events once it holds the txn: at the
//! grant, and on each push for a txn it holds.
//!
//! A txn's events wait in one of two places:
//!
//! - in memory, as a folded [`BarrierLog`];
//! - in its stored row alone. Such a txn is "stored", and the scheduler reads
//!   the row when it takes the txn.
//!
//! Memory holds at most `capacity` events per vShard. An event past it moves
//! its txn to stored: the row holds every saved event of the txn, so nothing
//! is dropped. Boot and a snapshot install mark the txns of the rows they
//! find as stored.
//!
//! An event whose row write failed stays in memory, past the bound. Its txn
//! becomes "unsaved": the row then holds a prefix of the txn's events, so
//! every later event of the txn stays in memory too and skips the row. The
//! row stays a prefix, so a restart that delivers the failed entry again
//! folds the events in log order.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use super::barrier_log::{BarrierEvent, BarrierLog};
use super::lock::TxnId;

/// The waiting events of one txn, as [`VShardReadResults::take`] hands
/// them out.
#[derive(Debug, Default, PartialEq)]
pub struct BufferedEvents {
    /// The events memory held, folded.
    pub memory: BarrierLog,
    /// Whether the txn's stored row holds events memory does not. Its
    /// events are the row's, extended with `memory`.
    pub stored: bool,
}

#[derive(Debug, Default)]
struct Buffered {
    logs: BTreeMap<TxnId, BarrierLog>,
    /// Sum of `event_count` over `logs`.
    events: usize,
    /// Txns whose stored row holds events memory does not.
    stored: BTreeSet<TxnId>,
    /// Txns with an event the stored row lacks.
    unsaved: BTreeSet<TxnId>,
}

impl Buffered {
    fn remove_log(&mut self, txn: TxnId) -> Option<BarrierLog> {
        let log = self.logs.remove(&txn)?;
        self.events = self.events.saturating_sub(log.event_count());
        Some(log)
    }

    /// Fold `log`, events after every event memory holds for `txn`.
    fn extend_log(&mut self, txn: TxnId, later: BarrierLog) {
        let mut log = self.remove_log(txn).unwrap_or_default();
        log.extend(later);
        self.events += log.event_count();
        self.logs.insert(txn, log);
    }

    /// Take `txn`'s waiting events, when it has any.
    fn take(&mut self, txn: TxnId) -> Option<BufferedEvents> {
        let memory = self.remove_log(txn);
        let stored = self.stored.remove(&txn);
        if memory.is_none() && !stored {
            return None;
        }
        Some(BufferedEvents {
            memory: memory.unwrap_or_default(),
            stored,
        })
    }

    /// Whether `txn` has waiting events.
    fn waits(&self, txn: TxnId) -> bool {
        self.logs.contains_key(&txn) || self.stored.contains(&txn)
    }
}

/// One vShard's waiting barrier events.
#[derive(Debug)]
pub struct VShardReadResults {
    vshard_id: u32,
    state: Mutex<Buffered>,
    /// Wakes the scheduler: an event arrived.
    pushed: Notify,
    /// Read-result entries the apply loop applied for the vShard, a finished
    /// txn's included.
    reads_applied: AtomicU64,
    /// The `(group, log index)` of the latest read-result entries applied,
    /// oldest first, at most [`READ_ENTRY_HISTORY`].
    read_entries: Mutex<VecDeque<(u64, u64)>>,
}

/// How many applied read-result entries a vShard's buffer names.
pub const READ_ENTRY_HISTORY: usize = 64;

impl VShardReadResults {
    fn new(vshard_id: u32) -> Self {
        Self {
            vshard_id,
            state: Mutex::new(Buffered::default()),
            pushed: Notify::new(),
            reads_applied: AtomicU64::new(0),
            read_entries: Mutex::new(VecDeque::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Buffered> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The vShard this buffer serves.
    pub fn vshard_id(&self) -> u32 {
        self.vshard_id
    }

    /// Count one read-result entry the apply loop applied, at `log_index`
    /// of `group_id`.
    pub fn note_read_applied(&self, group_id: u64, log_index: u64) {
        self.reads_applied.fetch_add(1, Ordering::Relaxed);
        let mut entries = self.read_entries.lock().unwrap_or_else(|p| p.into_inner());
        if entries.len() == READ_ENTRY_HISTORY {
            entries.pop_front();
        }
        entries.push_back((group_id, log_index));
    }

    /// The `(group, log index)` of the latest read-result entries applied
    /// for the vShard since this buffer was created, oldest first.
    pub fn read_entries(&self) -> Vec<(u64, u64)> {
        self.read_entries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .copied()
            .collect()
    }

    /// How many read-result entries the apply loop applied for the vShard
    /// since this buffer was created.
    pub fn reads_applied(&self) -> u64 {
        self.reads_applied.load(Ordering::Relaxed)
    }

    /// Whether an event of `txn` is missing from its stored row. Every later
    /// event of `txn` then skips the row.
    pub fn is_unsaved(&self, txn: TxnId) -> bool {
        self.lock().unsaved.contains(&txn)
    }

    /// Whether some txn of the vShard has an event its stored row lacks.
    pub fn has_unsaved(&self) -> bool {
        !self.lock().unsaved.is_empty()
    }

    /// Fold `event` of `txn`. `saved` says the event's row write
    /// succeeded.
    ///
    /// A saved event of a stored txn stays in its row alone. A saved event
    /// past `capacity` moves its txn to stored. An unsaved event stays in
    /// memory whatever the bound, and marks its txn unsaved.
    pub fn push(&self, txn: TxnId, event: BarrierEvent, capacity: usize, saved: bool) {
        {
            let mut state = self.lock();
            let in_row_alone = saved && !state.unsaved.contains(&txn);
            if !in_row_alone {
                state.unsaved.insert(txn);
            }
            let skip = if !in_row_alone {
                false
            } else if state.stored.contains(&txn) {
                true
            } else {
                let grows = state.logs.get(&txn).is_none_or(|log| log.accepts(&event));
                if grows && state.events >= capacity {
                    state.remove_log(txn);
                    state.stored.insert(txn);
                    true
                } else {
                    false
                }
            };
            if !skip {
                let mut later = BarrierLog::default();
                later.note(event);
                state.extend_log(txn, later);
            }
        }
        self.pushed.notify_one();
    }

    /// Take `txn`'s waiting events.
    pub fn take(&self, txn: TxnId) -> Option<BufferedEvents> {
        self.lock().take(txn)
    }

    /// Take the waiting events of every txn `held` names, in txn order.
    pub fn take_held(&self, held: impl Fn(TxnId) -> bool) -> Vec<(TxnId, BufferedEvents)> {
        let mut state = self.lock();
        let txns: BTreeSet<TxnId> = state
            .logs
            .keys()
            .chain(state.stored.iter())
            .copied()
            .filter(|txn| held(*txn))
            .collect();
        txns.into_iter()
            .filter_map(|txn| state.take(txn).map(|events| (txn, events)))
            .collect()
    }

    /// Hand back `earlier`, the events of `txn` a scheduler took and did
    /// not finish. They come before any event buffered since. `stored`
    /// says the txn's row holds events `earlier` lacks. A scheduler holds
    /// at most its in-flight backlog of txns, so the hand back takes no
    /// capacity check, and the next take returns them. It wakes no
    /// scheduler: the events are ones a scheduler took already.
    pub fn restore(&self, txn: TxnId, earlier: BufferedEvents) {
        let mut state = self.lock();
        let later = state.remove_log(txn);
        let mut log = earlier.memory;
        if let Some(later) = later {
            log.extend(later);
        }
        state.extend_log(txn, log);
        if earlier.stored {
            state.stored.insert(txn);
        }
    }

    /// Mark `txns` stored: their rows hold their events.
    pub fn mark_stored(&self, txns: impl IntoIterator<Item = TxnId>) {
        self.lock().stored.extend(txns);
        self.pushed.notify_one();
    }

    /// Replace every waiting event with the rows of `stored`. A snapshot
    /// install replaced the vShard's rows with the builder's.
    pub fn reset_to_stored(&self, stored: BTreeSet<TxnId>) {
        {
            let mut state = self.lock();
            *state = Buffered {
                stored,
                ..Buffered::default()
            };
        }
        self.pushed.notify_one();
    }

    /// Drop every waiting event of `txn`, which finished. Returns whether
    /// it had any.
    pub fn forget_txn(&self, txn: TxnId) -> bool {
        let mut state = self.lock();
        let unsaved = state.unsaved.remove(&txn);
        state.take(txn).is_some() || unsaved
    }

    /// Drop the events of every txn `finished` names: its position is
    /// applied, so no barrier of it opens again.
    pub fn discard_finished(&self, finished: impl Fn(TxnId) -> bool) {
        let mut state = self.lock();
        let done: Vec<TxnId> = state
            .logs
            .keys()
            .chain(state.stored.iter())
            .chain(state.unsaved.iter())
            .copied()
            .filter(|txn| finished(*txn))
            .collect();
        for txn in done {
            state.take(txn);
            state.unsaved.remove(&txn);
        }
    }

    /// Resolves once an event was pushed since the last wake.
    pub async fn pushed(&self) {
        self.pushed.notified().await;
    }

    /// How many txns have waiting events, in memory or in their row.
    pub fn waiting_txns(&self) -> usize {
        let state = self.lock();
        state
            .logs
            .keys()
            .filter(|txn| !state.stored.contains(txn))
            .count()
            + state.stored.len()
    }

    /// Whether `txn` has waiting events.
    pub fn waits(&self, txn: TxnId) -> bool {
        self.lock().waits(txn)
    }
}

/// The waiting barrier events of every vShard of this node.
#[derive(Debug, Default)]
pub struct CalvinReadResults {
    by_vshard: Mutex<HashMap<u32, Arc<VShardReadResults>>>,
}

impl CalvinReadResults {
    /// The buffer of `vshard_id`, created empty on first use.
    pub fn vshard(&self, vshard_id: u32) -> Arc<VShardReadResults> {
        let mut by_vshard = self.by_vshard.lock().unwrap_or_else(|p| p.into_inner());
        Arc::clone(
            by_vshard
                .entry(vshard_id)
                .or_insert_with(|| Arc::new(VShardReadResults::new(vshard_id))),
        )
    }

    /// How many txns of `vshard_id` have waiting events.
    pub fn waiting_txns(&self, vshard_id: u32) -> usize {
        self.by_vshard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&vshard_id)
            .map_or(0, |buffer| buffer.waiting_txns())
    }

    /// Drop the buffer of `vshard_id`, which left this node.
    pub fn forget(&self, vshard_id: u32) {
        self.by_vshard
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&vshard_id);
    }
}

#[cfg(test)]
#[path = "read_results_tests.rs"]
mod tests;
