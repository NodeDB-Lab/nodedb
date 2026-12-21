// SPDX-License-Identifier: BUSL-1.1

//! Retention pruning of `_system.collection_purge_log`.
//!
//! Only a replicated `PruneCollectionPurgeLog` entry prunes, at the cutoff
//! it carries. Every node applies the entry at the same log position over
//! the same rows, so every node keeps the same rows and floors.

use std::collections::BTreeMap;

use redb::{ReadableDatabase, ReadableTable, TableError};

use super::collection_purge_log::{
    COLLECTION_PURGE_FLOORS, COLLECTION_PURGE_LOG, StoredPurgeRecord,
};
use super::types::{SystemCatalog, catalog_err};

impl SystemCatalog {
    /// Prune every row purged before `cutoff_ms`, in one write transaction.
    ///
    /// Each scope's floor rises to the highest position it pruned, and every
    /// row of the scope at or below the floor goes, so the floor alone tells
    /// what the log no longer holds. A floor never moves down. Returns the
    /// number of rows removed.
    pub fn prune_collection_purge_log(&self, cutoff_ms: u64) -> crate::Result<usize> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("purge log prune txn", e))?;
        let removed;
        {
            let mut floors = txn
                .open_table(COLLECTION_PURGE_FLOORS)
                .map_err(|e| catalog_err("open purge floors", e))?;
            let mut log = txn
                .open_table(COLLECTION_PURGE_LOG)
                .map_err(|e| catalog_err("open purge log", e))?;
            let mut rows: Vec<((u64, u64), u64, String, u64)> = Vec::new();
            for row in log
                .range(..)
                .map_err(|e| catalog_err("range purge log", e))?
            {
                let (key, value) = row.map_err(|e| catalog_err("read purge log", e))?;
                let (db, tenant, index, name) = key.value();
                let record: StoredPurgeRecord = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("decode purge record", e))?;
                rows.push(((db, tenant), index, name.to_string(), record.purged_at_ms));
            }
            let mut raised: BTreeMap<(u64, u64), u64> = BTreeMap::new();
            for (scope, index, _, at_ms) in &rows {
                if *at_ms < cutoff_ms {
                    let floor = raised.entry(*scope).or_insert(0);
                    *floor = (*floor).max(*index);
                }
            }
            for (scope, floor) in raised.iter_mut() {
                let stored = floors
                    .get(*scope)
                    .map_err(|e| catalog_err("read purge floor", e))?
                    .map_or(0, |v| v.value());
                *floor = (*floor).max(stored);
            }
            let mut count = 0usize;
            for (scope, index, name, _) in &rows {
                if raised.get(scope).is_some_and(|floor| index <= floor) {
                    log.remove((scope.0, scope.1, *index, name.as_str()))
                        .map_err(|e| catalog_err("prune purge log row", e))?;
                    count += 1;
                }
            }
            for (scope, floor) in raised {
                floors
                    .insert(scope, floor)
                    .map_err(|e| catalog_err("raise purge floor", e))?;
            }
            removed = count;
        }
        txn.commit()
            .map_err(|e| catalog_err("purge log prune commit", e))?;
        Ok(removed)
    }

    /// The purge time of the oldest row on record, in milliseconds. `None`
    /// when the log is empty.
    pub fn oldest_collection_purge_ms(&self) -> crate::Result<Option<u64>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("purge log read txn", e))?;
        let log = match txn.open_table(COLLECTION_PURGE_LOG) {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(catalog_err("open purge log", e)),
        };
        let mut oldest: Option<u64> = None;
        for row in log
            .range(..)
            .map_err(|e| catalog_err("range purge log", e))?
        {
            let (_, value) = row.map_err(|e| catalog_err("read purge log", e))?;
            let record: StoredPurgeRecord = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("decode purge record", e))?;
            oldest = Some(oldest.map_or(record.purged_at_ms, |o| o.min(record.purged_at_ms)));
        }
        Ok(oldest)
    }
}

#[cfg(test)]
#[path = "collection_purge_prune_tests.rs"]
mod tests;
