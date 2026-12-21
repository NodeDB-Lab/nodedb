// SPDX-License-Identifier: BUSL-1.1

//! The LSN ↔ commit-time map of an archive, built offline from the
//! `TimeAnchor` records of its segments.

use nodedb_types::temporal::{LsnTimeAnchor, LsnTimeError, LsnTimeMap};
use tracing::warn;

const NANOS_PER_MICRO: u64 = 1_000;

/// The last nanosecond of the microsecond `micros`: a target names a whole
/// microsecond, so a commit anywhere inside it is at or before the target.
pub fn target_ns(micros: u64) -> u64 {
    micros
        .saturating_mul(NANOS_PER_MICRO)
        .saturating_add(NANOS_PER_MICRO - 1)
}

/// Commit-time anchors read from archived segments.
#[derive(Debug, Clone)]
pub struct Timeline {
    map: LsnTimeMap,
}

impl Timeline {
    /// Anchors in LSN order. The map is unbounded, so no anchor is thinned
    /// away. An anchor that does not advance time is skipped: its records
    /// fall to the next anchor, which is later, so a lookup never returns an
    /// LSN committed after its target.
    pub fn from_anchors(anchors: impl IntoIterator<Item = LsnTimeAnchor>) -> Self {
        let mut map = LsnTimeMap::with_cap(usize::MAX);
        for anchor in anchors {
            if let Err(error) = map.push(anchor) {
                warn!(lsn = anchor.lsn, %error, "archived WAL time anchor skipped");
            }
        }
        Self { map }
    }

    /// The highest anchored LSN committed at or before `target_ns`.
    pub fn lsn_at_or_before(&self, target_ns: u64) -> Result<u64, LsnTimeError> {
        self.map.lsn_at_or_before(target_ns)
    }
}

#[cfg(test)]
#[path = "timeline_tests.rs"]
mod tests;
