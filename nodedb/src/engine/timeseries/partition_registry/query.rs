// SPDX-License-Identifier: BUSL-1.1

//! Query-side partition selection: overlap pruning and the retention expiry
//! scan.

use nodedb_types::timeseries::{PartitionState, TimeRange};

use nodedb_columnar::VersionCut;

use super::entry::{PartitionEntry, PartitionKey};
use super::registry::PartitionRegistry;

/// Whether a read at `cut` sees rows of `entry` past any TRUNCATE end.
pub fn open_at_cut(entry: &PartitionEntry, cut: VersionCut) -> bool {
    match cut {
        VersionCut::Current => entry.meta.open_at(None),
        VersionCut::At(at) => entry.meta.open_at(Some(at)),
        VersionCut::All => true,
    }
}

impl PartitionRegistry {
    /// The partitions overlapping `range` that hold rows a read at `cut`
    /// sees. A partition a TRUNCATE ended at or below the cut holds none:
    /// a current read skips every ended partition, an audit read skips none.
    pub fn query_partitions(&self, range: &TimeRange, cut: VersionCut) -> Vec<&PartitionEntry> {
        self.partitions
            .values()
            .filter(|e| e.meta.is_queryable() && e.meta.overlaps(range) && open_at_cut(e, cut))
            .collect()
    }

    /// The partitions a TRUNCATE has not ended: those a current read sees.
    pub fn current_partitions(&self) -> impl Iterator<Item = &PartitionEntry> {
        self.partitions
            .values()
            .filter(|e| e.meta.state != PartitionState::Deleted && e.meta.ended_at.is_none())
    }

    /// Find partitions eligible for retention drop.
    ///
    /// When `bitemporal` is true, staleness is evaluated against each
    /// millisecond of the partition's `max_system_ts` ordinal (falling back
    /// to `max_ts` when 0 —
    /// partitions written before bitemporal tracking existed). This
    /// lets a late-arriving backfill with old event-time but current
    /// system-time survive the retention window.
    pub fn find_expired(&self, now_ms: i64, bitemporal: bool) -> Vec<PartitionKey> {
        if self.config.retention_period_ms == 0 {
            return Vec::new();
        }
        let cutoff = now_ms - self.config.retention_period_ms as i64;
        self.partitions
            .iter()
            .filter(|(_, e)| {
                let axis_ts = if bitemporal && e.meta.max_system_ts > 0 {
                    nodedb_types::ordinal_to_ms(e.meta.max_system_ts)
                } else {
                    e.meta.max_ts
                };
                axis_ts < cutoff && e.meta.state != PartitionState::Deleted
            })
            .map(|(key, _)| key.clone())
            .collect()
    }
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
