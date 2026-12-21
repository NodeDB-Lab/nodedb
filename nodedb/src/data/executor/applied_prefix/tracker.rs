// SPDX-License-Identifier: BUSL-1.1

//! What this core knows about the applied prefix of the WAL.
//!
//! Every request from the Control Plane carries the node's outcome floor F:
//! every record at or below F that any core receives has a final outcome. The
//! core keeps the highest F it has read, and the set of LSNs above F that it
//! applied itself. Together they are the [`ReplayStamp`] a checkpoint takes.
//!
//! ## Why a record at or below F is in every later artifact
//!
//! A record routed here has a final outcome only once this core answered it,
//! and the core answers after the apply. The request carrying F reaches the
//! core after that answer, so every record at or below F that this core
//! applies is applied before the core reads F.
//!
//! ## Bounded size
//!
//! The set holds ranges, pruned as F advances, so it holds only the records
//! this core applied while an older record was in flight. A window held until
//! restart keeps F down for the rest of the process, so the set can still
//! grow. Past [`MAX_APPLIED_RANGES`] ranges the tracker drops the set and
//! refuses to stamp until F passes the highest LSN it dropped. Every dropped
//! LSN is then at or below F. A refused stamp fails the checkpoint, which
//! costs WAL growth and never data.
//!
//! ## After boot
//!
//! Restart replay decides every record in the WAL before the core serves a
//! request: it applies the record, or a stamp, a tombstone or an abort marker
//! says it must not. [`AppliedPrefix::seed_replayed_through`] therefore
//! raises the floor to the highest LSN replay read, before replay starts.
//! Nothing checkpoints until replay ends, and every request after boot
//! carries an LSN minted after replay, above every record replay read.

use super::ranges::LsnRanges;
use super::stamp::ReplayStamp;
use crate::types::Lsn;

/// Most ranges the applied set holds before the tracker drops it.
pub(in crate::data::executor) const MAX_APPLIED_RANGES: usize = 65_536;

/// Why the tracker cannot state what an artifact written now holds.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "the applied set above outcome floor {floor} passed {MAX_APPLIED_RANGES} ranges and was \
     dropped; a stamp is exact again once the floor reaches lsn {dropped_through}"
)]
pub(crate) struct StampUnavailable {
    pub floor: u64,
    pub dropped_through: u64,
}

impl From<StampUnavailable> for crate::Error {
    fn from(e: StampUnavailable) -> Self {
        crate::Error::Storage {
            engine: "checkpoint".to_string(),
            detail: e.to_string(),
        }
    }
}

/// The core's view of the node's outcome floor and of what it applied above
/// it.
#[derive(Debug)]
pub(in crate::data::executor) struct AppliedPrefix {
    outcome_floor: Lsn,
    /// LSNs above `outcome_floor` this core applied. Empty while `dropped`.
    applied_above: LsnRanges,
    /// Highest LSN applied since the set was dropped. `None` while the set is
    /// exact.
    dropped: Option<u64>,
}

impl AppliedPrefix {
    /// A core that has read no floor yet.
    pub(in crate::data::executor) fn new() -> Self {
        Self {
            outcome_floor: Lsn::ZERO,
            applied_above: LsnRanges::default(),
            dropped: None,
        }
    }

    /// Read the floor a request carried. The kept floor never decreases.
    pub(in crate::data::executor) fn observe_outcome_floor(&mut self, floor: Lsn) {
        if floor <= self.outcome_floor {
            return;
        }
        self.outcome_floor = floor;
        self.applied_above.prune_through(floor.as_u64());
        if self
            .dropped
            .is_some_and(|dropped| dropped <= floor.as_u64())
        {
            self.dropped = None;
        }
    }

    /// Raise the floor to `lsn`, the highest LSN restart replay reads. Called
    /// before replay starts.
    pub(in crate::data::executor) fn seed_replayed_through(&mut self, lsn: Lsn) {
        self.observe_outcome_floor(lsn);
    }

    /// Record that this core applied the record at `lsn`.
    pub(in crate::data::executor) fn note_applied(&mut self, lsn: Lsn) {
        let lsn = lsn.as_u64();
        if lsn <= self.outcome_floor.as_u64() {
            return;
        }
        if let Some(dropped) = self.dropped.as_mut() {
            *dropped = (*dropped).max(lsn);
            return;
        }
        self.applied_above.insert(lsn);
        if self.applied_above.range_count() > MAX_APPLIED_RANGES {
            self.dropped = Some(self.applied_above.max().unwrap_or(lsn).max(lsn));
            self.applied_above.clear();
        }
    }

    /// What an artifact written now holds.
    pub(in crate::data::executor) fn stamp(&self) -> Result<ReplayStamp, StampUnavailable> {
        if let Some(dropped_through) = self.dropped {
            return Err(StampUnavailable {
                floor: self.outcome_floor.as_u64(),
                dropped_through,
            });
        }
        let mut stamp = ReplayStamp::through(self.outcome_floor.as_u64());
        stamp.applied_above = self.applied_above.to_ranges();
        Ok(stamp)
    }

    /// The highest outcome floor this core has read.
    pub(in crate::data::executor) fn outcome_floor(&self) -> Lsn {
        self.outcome_floor
    }
}

#[cfg(test)]
#[path = "tracker_tests.rs"]
mod tests;
