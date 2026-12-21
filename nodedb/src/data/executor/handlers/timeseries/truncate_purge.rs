// SPDX-License-Identifier: BUSL-1.1

//! Purge of the partitions a timeseries `TRUNCATE` ended.
//!
//! A partition a TRUNCATE ended at `E` holds rows only a read below `E`
//! sees. A purge at horizon `H >= E` removes it: no read at or above the
//! horizon sees a row of it. A partition ended above the horizon, and every
//! current partition, stays.
//!
//! The end lives on the partition itself, so removing the partition removes
//! the end with it. No separate record of the truncate is left to hide
//! anything.

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

use super::truncate::remove_dir_tree;

impl CoreLoop {
    /// Remove every partition of the timeseries collection `collection`
    /// that a TRUNCATE ended at or below the ordinal `horizon`. Returns the
    /// number of partitions removed. A collection with no partition on
    /// this core purges nothing.
    ///
    /// The collection stamp lands on disk first, so it names the records of
    /// every removed partition and replay never appends them again. `Err`
    /// when the stamp or a partition directory does not write or remove;
    /// the partitions removed before it stay removed.
    ///
    /// No WAL record is appended here: the caller owns the audit record that
    /// covers the batch.
    pub(in crate::data::executor) fn purge_timeseries_truncated_below(
        &mut self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        horizon: i64,
    ) -> crate::Result<usize> {
        self.ensure_ts_registry(tid, database_id, collection)?;
        let key = (database_id, tid, collection.to_string());
        let purgeable: Vec<(
            crate::engine::timeseries::partition_registry::PartitionKey,
            String,
        )> = self
            .ts_registries
            .get(&key)
            .map(|registry| {
                registry
                    .iter()
                    .filter(|(_, entry)| {
                        entry.meta.state != nodedb_types::timeseries::PartitionState::Deleted
                            && entry.meta.ended_at.is_some_and(|end| end <= horizon)
                    })
                    .map(|(partition_key, entry)| (partition_key.clone(), entry.dir_name.clone()))
                    .collect()
            })
            .unwrap_or_default();
        if purgeable.is_empty() {
            return Ok(0);
        }
        self.persist_ts_collection_stamp(&key)?;
        let ts_dir = self.ts_dir_of(&key);
        let mut removed: Vec<String> = Vec::with_capacity(purgeable.len());
        let mut outcome = Ok(());
        for (partition_key, dir_name) in purgeable {
            if let Err(e) = remove_dir_tree(&ts_dir.join(&dir_name)) {
                outcome = Err(e);
                break;
            }
            if let Some(registry) = self.ts_registries.get_mut(&key) {
                registry.mark_deleted(&partition_key);
            }
            removed.push(dir_name);
        }
        if !removed.is_empty() {
            self.release_ts_partitions(database_id, tid, collection, &removed);
            self.continuous_agg_mgr.forget_partitions(
                database_id.as_u64(),
                tid.as_u64(),
                collection,
                &removed,
            );
            self.persist_dirty_cagg_images();
            self.checkpoint_coordinator
                .mark_dirty("timeseries", removed.len());
        }
        outcome.map(|()| removed.len())
    }
}

#[cfg(test)]
#[path = "truncate_purge_tests.rs"]
mod tests;
