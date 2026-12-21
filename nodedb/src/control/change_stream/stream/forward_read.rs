// SPDX-License-Identifier: BUSL-1.1

//! The leader's read of one partition for a follower: the events past the
//! follower's position, across every tenant and database, from this node's
//! own stream. This read is internal to the feed. A consumer's replay stays
//! scoped to its tenant (see [`super::catch_up`]).
//!
//! The ring serves the stretch it holds. Below the ring, the settled events
//! pending for the journal and the journal's rows serve the stretch the
//! ring evicted. The read stops at the feed's `through`, the settled
//! frontier, and returns at most a bounded number of events.
//!
//! A follower position below what this node holds, after retention or a
//! snapshot install, cannot be served. The run then starts at the lowest
//! position above which this node holds every event, and the follower
//! records the hole. That is the one hole the feed makes, and every cursor
//! below it resets.

use crate::event::cdc::CdcOffset;

use super::bus::ChangeStream;
use super::catch_up::merge;
use super::ring::AppendedRun;
use super::{ChangePartition, SequencedChangeEvent};

/// Events one forwarded run carries at most.
pub const FORWARD_RUN_EVENTS: usize = 1024;

impl ChangeStream {
    /// The next run of `partition` for a follower that holds every event up
    /// to `after`, with at most `limit` events. `None` when this node holds
    /// nothing past `after`.
    ///
    /// The run's `after` is `after`, or the lowest position above which
    /// this node holds every event when that lies above `after`: a hole. A
    /// run with no event covers a stretch with none, up to the frontier.
    pub(crate) fn forward_run(
        &self,
        partition: ChangePartition,
        after: CdcOffset,
        limit: usize,
    ) -> crate::Result<Option<AppendedRun>> {
        let limit = limit.max(1);
        let mut run_after = after;
        let mut from = after;
        loop {
            let (floor, held_from) = {
                let state = self.lock();
                let Some((floor, through)) = state.ring.feed_continuity(partition) else {
                    return Ok(None);
                };
                if from < floor {
                    // This node lacks every event up to its floor.
                    run_after = floor;
                    from = floor;
                }
                let held_from = state
                    .ring
                    .feed_bounds(partition)
                    .map_or(floor, |(_, held_from)| held_from);
                if from >= held_from {
                    let mut events = state.ring.events_after(partition, from);
                    let mut run_through = through.max(from);
                    if events.len() > limit {
                        events.truncate(limit);
                        if let Some(last) = events.last() {
                            run_through = last.position();
                        }
                    }
                    if events.is_empty() && run_through == after {
                        return Ok(None);
                    }
                    return Ok(Some(AppendedRun {
                        partition,
                        after: run_after,
                        through: run_through,
                        events,
                    }));
                }
                (floor, held_from)
            };
            // The ring evicted events in `(from, held_from]`.
            let Some(journal) = self.journal.get() else {
                // No journal keeps them: the run starts above them.
                run_after = held_from;
                from = held_from;
                continue;
            };
            // Pending first: an event the journal takes meanwhile is in the
            // journal read below.
            let (pending, pending_through) =
                self.pending_between(partition, from, held_from, limit);
            let read = journal.read(partition, from, held_from, None, limit)?;
            if let Some(kept_after) = read.after.filter(|kept_after| from < *kept_after) {
                // Retention dropped the journal's rows up to `kept_after`.
                run_after = kept_after;
                from = kept_after;
                continue;
            }
            let journaled = read
                .changes
                .into_iter()
                .map(|change| {
                    SequencedChangeEvent::new(
                        partition,
                        change.position,
                        floor,
                        change.database_id,
                        change.event,
                    )
                })
                .collect();
            let mut scanned = pending_through.min(read.scanned_through);
            let mut events = merge(pending, journaled);
            events.retain(|event| event.position() <= scanned);
            if events.len() >= limit {
                events.truncate(limit);
                if let Some(last) = events.last() {
                    scanned = last.position();
                }
            }
            if events.is_empty() {
                // No event lies in `(from, held_from]`: a bounded read
                // stops early only past an event it took. The run goes on
                // above the stretch.
                from = held_from;
                continue;
            }
            return Ok(Some(AppendedRun {
                partition,
                after: run_after,
                through: scanned,
                events,
            }));
        }
    }

    /// The pending events of `partition` in `(from, upto]`, at most
    /// `limit`, and the position up to which they are every such event.
    fn pending_between(
        &self,
        partition: ChangePartition,
        from: CdcOffset,
        upto: CdcOffset,
        limit: usize,
    ) -> (Vec<SequencedChangeEvent>, CdcOffset) {
        let ChangePartition(group_id) = partition;
        let state = self.lock();
        let mut taken: Vec<SequencedChangeEvent> = Vec::new();
        let Some(pending) = state.group_pending.get(&group_id) else {
            return (taken, upto);
        };
        let start = pending.partition_point(|event| event.position() <= from);
        for event in &pending[start..] {
            if event.position() > upto {
                break;
            }
            if taken.len() == limit {
                let through = taken.last().map_or(from, SequencedChangeEvent::position);
                return (taken, through);
            }
            taken.push(event.clone());
        }
        (taken, upto)
    }
}

#[cfg(test)]
#[path = "forward_read_tests.rs"]
mod tests;
