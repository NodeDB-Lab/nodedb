// SPDX-License-Identifier: BUSL-1.1

//! Publishing a data group's settled entries, in log order.
//!
//! An entry's events become visible only when the apply loop settles the
//! entry, after every earlier entry of its group. Consecutive entries held
//! in memory publish as one run. A spilled entry publishes page by page
//! from the journal, then its held tail. Every run is bounded by one page or
//! by the entries held in memory, so a settle holds at most one page of a
//! large entry.
//!
//! A run never claims a position it has not appended: an intermediate run's
//! `through` is the last position it carries, so the next run's events stay
//! above the feed's `through` and the ring takes them.
//!
//! The ring stays bounded. A page past its capacity evicts older events,
//! and a cursor below them catches up from the journal (see
//! [`super::catch_up`]). A live subscriber that lags resets, as on any
//! overflow of the broadcast channel.

use std::collections::BTreeSet;

use crate::event::cdc::CdcOffset;

use super::ChangePartition;
use super::bus::{BusState, ChangeStream};
use super::ring::{AppendedRun, ChangeRun, PositionedChange};
use super::staged::SPILL_EVENTS;

/// What a settle published.
#[derive(Debug, Default)]
pub struct Settled {
    /// Events the ring took that it did not hold yet.
    pub events: usize,
    /// The collections those events name.
    pub collections: BTreeSet<String>,
}

impl Settled {
    fn note(&mut self, run: &AppendedRun) {
        self.events += run.events.len();
        for event in &run.events {
            if !self.collections.contains(&event.collection) {
                self.collections.insert(event.collection.clone());
            }
        }
    }
}

/// The next spilled entry of a settle, with the tail it holds in memory.
struct SpilledEntry {
    log_index: u64,
    spilled_through: CdcOffset,
    tail: Vec<PositionedChange>,
}

impl ChangeStream {
    /// Whether a settle of `group_id`'s entries up to `last` reads spilled
    /// pages back from the journal.
    pub(crate) fn settles_from_journal(&self, group_id: u64, last: u64) -> bool {
        self.lock()
            .staged
            .range((group_id, 0)..=(group_id, last))
            .any(|(_, entry)| entry.spilled_through.is_some())
    }

    /// Publish the staged changes of `group_id`'s entries `first..=last`,
    /// which the apply loop settled in log order, with no forwarding.
    #[cfg(test)]
    pub(crate) fn settle_group(&self, group_id: u64, first: u64, last: u64) -> Settled {
        self.settle_group_with(group_id, first, last, || {})
    }

    /// Publish the staged changes of `group_id`'s entries `first..=last`,
    /// which the apply loop settled in log order. Calls `after_run` once
    /// the ring took each run, outside the stream's lock: the forwarder
    /// sends each run before the ring evicts it.
    pub(crate) fn settle_group_with(
        &self,
        group_id: u64,
        first: u64,
        last: u64,
        mut after_run: impl FnMut(),
    ) -> Settled {
        let partition = ChangePartition(group_id);
        let after = Some(CdcOffset::whole_index(first.saturating_sub(1)));
        let mut settled = Settled::default();
        let mut carried: Vec<PositionedChange> = Vec::new();
        loop {
            let spilled = {
                let mut guard = self.lock();
                let state = &mut *guard;
                let mut changes = std::mem::take(&mut carried);
                let spilled = take_until_spilled(state, group_id, first, last, &mut changes);
                let through = spilled
                    .as_ref()
                    .map_or(CdcOffset::whole_index(last), |entry| {
                        CdcOffset::whole_index(entry.log_index.saturating_sub(1))
                    });
                let appended = self.append_locked(
                    state,
                    ChangeRun {
                        partition,
                        after,
                        through,
                        changes,
                    },
                );
                settled.note(&appended);
                self.queue_group(state, group_id, &appended);
                spilled
            };
            after_run();
            let Some(entry) = spilled else {
                return settled;
            };
            self.publish_spilled(partition, after, &entry, &mut settled, &mut after_run);
            carried = entry.tail;
        }
    }

    /// Publish the spilled pages of `entry` from the journal, in order. The
    /// journal holds them already, so none waits for the floor save.
    ///
    /// A page that does not read back leaves a hole at the entry's spilled
    /// stretch: the floor rises past it, and every cursor below it resets.
    fn publish_spilled(
        &self,
        partition: ChangePartition,
        after: Option<CdcOffset>,
        entry: &SpilledEntry,
        settled: &mut Settled,
        after_run: &mut impl FnMut(),
    ) {
        let Some(journal) = self.journal.get() else {
            return;
        };
        let mut from = CdcOffset::whole_index(entry.log_index.saturating_sub(1));
        while from < entry.spilled_through {
            let page =
                match journal.read(partition, from, entry.spilled_through, None, SPILL_EVENTS) {
                    Ok(page) => page,
                    Err(error) => {
                        let ChangePartition(group_id) = partition;
                        tracing::error!(
                            group_id,
                            log_index = entry.log_index,
                            %error,
                            "a spilled page of change events did not read back from the change \
                             journal; the feed records a hole over it"
                        );
                        crate::diag::change_journal_failed(group_id, "spilled page read", &error);
                        self.lock()
                            .ring
                            .raise_floor(partition, entry.spilled_through);
                        return;
                    }
                };
            {
                let mut state = self.lock();
                let appended = self.append_locked(
                    &mut state,
                    ChangeRun {
                        partition,
                        after,
                        through: page.scanned_through,
                        changes: page.changes,
                    },
                );
                settled.note(&appended);
            }
            after_run();
            from = page.scanned_through;
        }
    }
}

/// Take `group_id`'s staged entries up to `last` in log order, moving the
/// held events of each into `changes`, until a spilled entry. Returns that
/// entry. An entry below `first` settled in an earlier pass without this
/// node ever publishing it, so it is dropped.
fn take_until_spilled(
    state: &mut BusState,
    group_id: u64,
    first: u64,
    last: u64,
    changes: &mut Vec<PositionedChange>,
) -> Option<SpilledEntry> {
    while let Some(key) = state
        .staged
        .range((group_id, 0)..=(group_id, last))
        .next()
        .map(|(key, _)| *key)
    {
        let entry = state.staged.remove(&key)?;
        state.held.sub(entry.held.len());
        if key.1 < first {
            continue;
        }
        if let Some(spilled_through) = entry.spilled_through {
            return Some(SpilledEntry {
                log_index: key.1,
                spilled_through,
                tail: entry.held,
            });
        }
        changes.extend(entry.held);
    }
    None
}

#[cfg(test)]
#[path = "settle_tests.rs"]
mod tests;
