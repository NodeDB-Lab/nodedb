// SPDX-License-Identifier: BUSL-1.1

//! Take events off one core's ring, and learn when the ring dropped some.
//!
//! The core numbers its events contiguously. An event that does not follow
//! the last one taken means the ring dropped the numbers in between. So does
//! a ring that ran empty while the core's emitted counter, read before the
//! drain, is above the last number taken: the core emitted events the ring
//! no longer holds.
//!
//! A tail drop hands the dropped numbers to WAL catch-up: the cursor counts
//! them as taken, since each one's record is in the WAL recovery replays.
//!
//! The cursor also advances the consumer's safe prefix. Before a drain it
//! reads the final-outcome bound, then the emitted counter. Every record at
//! or below the bound was applied and emitted its events before the bound
//! was read, so once the cursor has taken every event up to the counter, and
//! the ring dropped none of them, every event of those records was taken.

use crate::event::bus::EventConsumerRx;
use crate::event::consumer_helpers::{DRAIN_BATCH_LIMIT, detect_sequence_gap, record_event};
use crate::event::metrics::CoreMetrics;
use crate::event::types::WriteEvent;
use crate::types::Lsn;

/// The events one drain took, in ring order.
#[derive(Debug)]
pub struct Drained {
    pub events: Vec<WriteEvent>,
    /// The ring dropped at least one event before or during this drain.
    pub dropped: bool,
}

/// A final-outcome bound and the emitted counter read after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SafeSnapshot {
    final_bound: Lsn,
    emitted: u64,
}

/// Position of the consumer in one core's event numbers.
#[derive(Debug, Default)]
pub struct RingCursor {
    last_sequence: u64,
    pending: Option<SafeSnapshot>,
}

impl RingCursor {
    pub fn new() -> Self {
        Self::default()
    }

    /// The highest event number taken, a tail drop's numbers included.
    pub fn last_sequence(&self) -> u64 {
        self.last_sequence
    }

    /// Remember a snapshot to advance the safe prefix by, unless one is
    /// waiting. Read `final_bound` before `emitted`.
    pub fn take_snapshot(&mut self, final_bound: Lsn, emitted: u64) {
        if self.pending.is_none() {
            self.pending = Some(SafeSnapshot {
                final_bound,
                emitted,
            });
        }
    }

    /// The bound of the waiting snapshot once every event it counted was
    /// taken. Clears the snapshot.
    pub fn settled_bound(&mut self) -> Option<Lsn> {
        match self.pending {
            Some(snapshot) if self.last_sequence >= snapshot.emitted => {
                self.pending = None;
                Some(snapshot.final_bound)
            }
            _ => None,
        }
    }

    /// Take up to [`DRAIN_BATCH_LIMIT`] events. `emitted_before` is the core's
    /// emitted counter, read before this call.
    pub fn drain(
        &mut self,
        rx: &mut EventConsumerRx,
        metrics: &CoreMetrics,
        core_id: usize,
        emitted_before: u64,
    ) -> Drained {
        let mut events = Vec::new();
        let mut dropped = false;
        let mut emptied = true;
        while let Some(event) = rx.try_recv() {
            if event.sequence != self.last_sequence.saturating_add(1) {
                detect_sequence_gap(core_id, &event, self.last_sequence, metrics);
                dropped = true;
            }
            self.last_sequence = self.last_sequence.max(event.sequence);
            events.push(event);
            if events.len() >= DRAIN_BATCH_LIMIT as usize {
                emptied = false;
                break;
            }
        }
        if emptied && self.last_sequence < emitted_before {
            metrics.record_drop(emitted_before - self.last_sequence);
            tracing::warn!(
                core_id,
                last_taken = self.last_sequence,
                emitted = emitted_before,
                "event ring dropped its newest events; WAL catch-up recovers them"
            );
            dropped = true;
            // The dropped numbers belong to WAL catch-up from here on: each
            // one's record is in the WAL the recovery replays. The cursor
            // counts them as taken, so a later snapshot can settle and the
            // next event on the ring is not a gap.
            self.last_sequence = emitted_before;
        }
        if dropped {
            // The waiting snapshot counted events the ring dropped.
            self.pending = None;
        }
        for event in &events {
            record_event(core_id, event, metrics);
        }
        Drained { events, dropped }
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
