// SPDX-License-Identifier: BUSL-1.1

//! Partition state transitions: delete, merge install, purge.

use nodedb_types::timeseries::PartitionState;

use super::entry::{PartitionEntry, PartitionKey};
use super::registry::PartitionRegistry;

impl PartitionRegistry {
    /// Mark a partition as deleted.
    pub fn mark_deleted(&mut self, key: &PartitionKey) -> bool {
        if let Some(entry) = self.partitions.get_mut(key) {
            entry.meta.state = PartitionState::Deleted;
            true
        } else {
            false
        }
    }

    /// Install a committed merge: every partition named in `sources` leaves
    /// the registry and `merged` joins it. `merged` goes through
    /// [`PartitionRegistry::insert_partition`], so a partition that shares
    /// its `min_ts` and is not a source stays reachable. Returns the key
    /// `merged` is filed under.
    pub fn install_merge(&mut self, merged: PartitionEntry, sources: &[String]) -> PartitionKey {
        self.partitions
            .retain(|_, entry| !sources.contains(&entry.dir_name));
        self.insert_partition(merged)
    }

    /// Take the partition filed under `key` out of the registry. The undo
    /// of an install calls it once the partition's directory is gone.
    pub fn remove(&mut self, key: &PartitionKey) -> Option<PartitionEntry> {
        self.partitions.remove(key)
    }

    /// The state the AUTO interval adapts by: the current interval and the
    /// ingest rate estimate. A flush moves it.
    pub fn adaptive_state(&self) -> AdaptiveState {
        AdaptiveState {
            interval: self.current_interval.clone(),
            rate: self.rate_estimator.clone(),
        }
    }

    /// Put back the adaptive state `state` held, for the undo of a flush.
    pub fn restore_adaptive_state(&mut self, state: AdaptiveState) {
        self.current_interval = state.interval;
        self.rate_estimator = state.rate;
    }
}

/// The AUTO interval's adaptive state of one registry.
#[derive(Debug, Clone, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct AdaptiveState {
    interval: nodedb_types::timeseries::PartitionInterval,
    rate: super::rate::RateEstimator,
}

impl PartitionRegistry {
    /// Remove deleted partitions from the registry (after physical cleanup).
    pub fn purge_deleted(&mut self) -> Vec<String> {
        let deleted: Vec<PartitionKey> = self
            .partitions
            .iter()
            .filter(|(_, e)| e.meta.state == PartitionState::Deleted)
            .map(|(key, _)| key.clone())
            .collect();

        let mut dirs = Vec::new();
        for key in deleted {
            self.partitions.remove(&key);
            dirs.push(key.dir_name);
        }
        dirs
    }
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod tests;
