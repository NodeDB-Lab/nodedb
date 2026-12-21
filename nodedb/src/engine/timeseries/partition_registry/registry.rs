// SPDX-License-Identifier: BUSL-1.1

//! PartitionRegistry core — struct definition, construction, partition creation,
//! interval management, and basic accessors.

use std::collections::BTreeMap;

use nodedb_types::timeseries::{
    PartitionInterval, PartitionMeta, PartitionState, TieredPartitionConfig,
};

use super::boundary::interval_bounds;
use super::entry::{PartitionEntry, PartitionKey, format_partition_dir};
use super::rate::RateEstimator;

/// One day, in milliseconds: the interval `Auto` starts at.
const DAY_MS: u64 = 86_400_000;

/// Registry of all partitions for one timeseries collection.
#[derive(Clone)]
pub struct PartitionRegistry {
    /// Partitions keyed by `min_ts` and directory name.
    pub(super) partitions: BTreeMap<PartitionKey, PartitionEntry>,
    /// Current effective interval (may differ from config if AUTO + adapted).
    pub(super) current_interval: PartitionInterval,
    /// Rate estimator for AUTO mode.
    pub(super) rate_estimator: RateEstimator,
    /// Collection config.
    pub(super) config: TieredPartitionConfig,
}

/// Resolve `Auto` to the initial adaptive duration (`DAY_MS`).
fn resolve_interval(interval: &PartitionInterval) -> PartitionInterval {
    match interval {
        PartitionInterval::Auto => PartitionInterval::Duration(DAY_MS),
        other => other.clone(),
    }
}

impl PartitionRegistry {
    pub fn new(config: TieredPartitionConfig) -> Self {
        let current_interval = resolve_interval(&config.partition_by);
        Self {
            partitions: BTreeMap::new(),
            current_interval,
            rate_estimator: RateEstimator::new(),
            config,
        }
    }

    /// Get or create a partition for a given timestamp.
    ///
    /// Returns the partition directory name and whether it's new.
    pub fn get_or_create_partition(&mut self, timestamp_ms: i64) -> (&PartitionEntry, bool) {
        let (start, end) = self.partition_boundaries(timestamp_ms);
        let dir_name = format_partition_dir(start, end);
        let key = self.key_of_dir(&dir_name).unwrap_or_else(|| PartitionKey {
            min_ts: timestamp_ms,
            dir_name: dir_name.clone(),
        });

        use std::collections::btree_map::Entry;
        match self.partitions.entry(key) {
            Entry::Occupied(e) => (e.into_mut(), false),
            Entry::Vacant(e) => {
                let entry = PartitionEntry {
                    meta: PartitionMeta {
                        min_ts: timestamp_ms,
                        max_ts: timestamp_ms,
                        row_count: 0,
                        size_bytes: 0,
                        schema_version: 1,
                        state: PartitionState::Active,
                        interval_ms: self.current_interval.as_millis().unwrap_or(0),
                        last_flushed_wal_lsn: 0,
                        column_stats: std::collections::HashMap::new(),
                        max_system_ts: 0,
                        ended_at: None,
                    },
                    dir_name,
                };
                (e.insert(entry), true)
            }
        }
    }

    /// Compute partition boundaries (start_ms, end_ms) for a given timestamp.
    ///
    /// A duration, a calendar month and a calendar year align as
    /// [`interval_bounds`] aligns them. `Unbounded` is one partition. `Auto`
    /// is resolved to a duration in `new()`, so any interval without bounds
    /// other than `Unbounded` falls back to one day.
    fn partition_boundaries(&self, timestamp_ms: i64) -> (i64, i64) {
        if matches!(self.current_interval, PartitionInterval::Unbounded) {
            return (0, i64::MAX);
        }
        interval_bounds(&self.current_interval, timestamp_ms)
            .or_else(|| interval_bounds(&PartitionInterval::Duration(DAY_MS), timestamp_ms))
            .unwrap_or((timestamp_ms, timestamp_ms))
    }

    /// Record ingest for adaptive interval algorithm.
    pub fn record_ingest(&mut self, row_count: u64, now_ms: i64) {
        self.rate_estimator.record(row_count, now_ms);
    }

    /// Seal a partition (mark immutable).
    pub fn seal_partition(&mut self, key: &PartitionKey) -> bool {
        if let Some(entry) = self.partitions.get_mut(key)
            && entry.meta.state == PartitionState::Active
        {
            entry.meta.state = PartitionState::Sealed;

            // AUTO mode: check size floor after sealing.
            if matches!(self.config.partition_by, PartitionInterval::Auto)
                && entry.meta.row_count < 1000
            {
                self.widen_interval();
            }
            return true;
        }
        false
    }

    /// Double the current interval (AUTO mode size floor promotion).
    fn widen_interval(&mut self) {
        self.current_interval = match &self.current_interval {
            PartitionInterval::Duration(ms) => {
                let doubled = ms * 2;
                if doubled >= 30 * 86_400_000 {
                    PartitionInterval::Month
                } else {
                    PartitionInterval::Duration(doubled)
                }
            }
            PartitionInterval::Month => PartitionInterval::Year,
            PartitionInterval::Year | PartitionInterval::Unbounded => PartitionInterval::Unbounded,
            other => other.clone(),
        };
    }

    /// Check if AUTO mode should narrow the interval (rate increased).
    pub fn maybe_narrow_interval(&mut self) {
        if !matches!(self.config.partition_by, PartitionInterval::Auto) {
            return;
        }
        let suggested = self.rate_estimator.suggest_interval();
        if let (Some(suggested_ms), Some(current_ms)) =
            (suggested.as_millis(), self.current_interval.as_millis())
            && suggested_ms < current_ms
        {
            self.current_interval = suggested;
        }
    }

    /// Update a partition's metadata (e.g., after flush updates row_count).
    pub fn update_meta(&mut self, key: &PartitionKey, meta: PartitionMeta) {
        if let Some(entry) = self.partitions.get_mut(key) {
            entry.meta = meta;
        }
    }

    /// Change the partition interval (online ALTER).
    /// Only affects new partitions — existing partitions keep their width.
    pub fn set_partition_interval(&mut self, interval: PartitionInterval) {
        self.current_interval = resolve_interval(&interval);
        self.config.partition_by = interval;
    }

    // -- Accessors --

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    /// Rows across every registered partition.
    pub fn total_row_count(&self) -> u64 {
        self.partitions.values().map(|e| e.meta.row_count).sum()
    }

    pub fn active_count(&self) -> usize {
        self.partitions
            .values()
            .filter(|e| e.meta.state == PartitionState::Active)
            .count()
    }

    pub fn sealed_count(&self) -> usize {
        self.partitions
            .values()
            .filter(|e| e.meta.state == PartitionState::Sealed)
            .count()
    }

    pub fn current_interval(&self) -> &PartitionInterval {
        &self.current_interval
    }

    pub fn rate(&self) -> f64 {
        self.rate_estimator.rate()
    }

    pub fn get(&self, key: &PartitionKey) -> Option<&PartitionEntry> {
        self.partitions.get(key)
    }

    /// Mutable access to a partition entry (for merge/compaction state updates).
    pub fn get_mut(&mut self, key: &PartitionKey) -> Option<&mut PartitionEntry> {
        self.partitions.get_mut(key)
    }

    /// The key of the partition in directory `dir_name`, if registered.
    pub fn key_of_dir(&self, dir_name: &str) -> Option<PartitionKey> {
        self.partitions
            .keys()
            .find(|key| key.dir_name == dir_name)
            .cloned()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&PartitionKey, &PartitionEntry)> {
        self.partitions.iter()
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
