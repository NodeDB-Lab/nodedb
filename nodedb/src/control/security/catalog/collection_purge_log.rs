// SPDX-License-Identifier: BUSL-1.1

//! `_system.collection_purge_log`: every collection hard-delete a sync client
//! can have missed, keyed by `(database, tenant)` and metadata log position.
//!
//! The metadata applier writes a row when it applies a `PurgeCollection`, at
//! the entry's metadata Raft log index. Every node applies the same entry at
//! the same index, and a group 0 snapshot carries the table, so every node
//! holds the same rows. A reconnecting sync client names the last position
//! it applied, and Origin replays every row past it.
//!
//! A replicated `PruneCollectionPurgeLog` entry prunes the rows purged
//! before the cutoff it carries, and raises each scope's `retention_floor`
//! to the highest pruned position (`collection_purge_prune.rs`). A client
//! whose position is below the floor can have missed a pruned purge, so it
//! gets a database resync instead.

use nodedb_types::Hlc;
use redb::{ReadableDatabase, ReadableTable, TableDefinition, TableError};

use super::types::{SystemCatalog, catalog_err};

/// Key: `(database_id, tenant_id, purge_index, collection)`. Value:
/// MessagePack [`StoredPurgeRecord`].
pub(super) const COLLECTION_PURGE_LOG: TableDefinition<(u64, u64, u64, &str), &[u8]> =
    TableDefinition::new("_system.collection_purge_log");

/// Key: `(database_id, tenant_id)`. Value: the highest purge position pruned
/// from the scope's log.
pub(super) const COLLECTION_PURGE_FLOORS: TableDefinition<(u64, u64), u64> =
    TableDefinition::new("_system.collection_purge_floors");

/// The value of one purge-log row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct StoredPurgeRecord {
    /// Incarnation of the purged collection.
    pub incarnation: Hlc,
    /// Wall-clock milliseconds of the purge: the metadata entry's stamp.
    pub purged_at_ms: u64,
}

/// One purge-log row with its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionPurge {
    pub database_id: u64,
    pub tenant_id: u64,
    /// Metadata Raft log index of the entry that committed the purge.
    pub purge_index: u64,
    pub name: String,
    pub record: StoredPurgeRecord,
}

/// The purge log of one `(database, tenant)` past a position, read in one
/// transaction with the scope's floor.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PurgeLogTail {
    /// The highest pruned purge position. Rows at or below it are gone.
    pub retention_floor: u64,
    /// Rows past the requested position, in position order.
    pub purges: Vec<CollectionPurge>,
}

impl SystemCatalog {
    /// Record `purge`.
    ///
    /// A row at or below the scope's floor is not written: it was pruned
    /// once, and a full-log replay on boot applies its entry again. A row
    /// already present stays as it is. Returns whether the row is on record
    /// after the call.
    pub fn record_collection_purge(&self, purge: &CollectionPurge) -> crate::Result<bool> {
        let scope = (purge.database_id, purge.tenant_id);
        let bytes = zerompk::to_msgpack_vec(&purge.record)
            .map_err(|e| catalog_err("encode purge record", e))?;
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("purge log write txn", e))?;
        let recorded;
        {
            let floors = txn
                .open_table(COLLECTION_PURGE_FLOORS)
                .map_err(|e| catalog_err("open purge floors", e))?;
            let floor = floors
                .get(scope)
                .map_err(|e| catalog_err("read purge floor", e))?
                .map_or(0, |v| v.value());
            let mut log = txn
                .open_table(COLLECTION_PURGE_LOG)
                .map_err(|e| catalog_err("open purge log", e))?;
            recorded = purge.purge_index > floor;
            if recorded {
                let key = (scope.0, scope.1, purge.purge_index, purge.name.as_str());
                let present = log
                    .get(key)
                    .map_err(|e| catalog_err("read purge log row", e))?
                    .is_some();
                if !present {
                    log.insert(key, bytes.as_slice())
                        .map_err(|e| catalog_err("insert purge log row", e))?;
                }
            }
        }
        txn.commit()
            .map_err(|e| catalog_err("purge log commit", e))?;
        Ok(recorded)
    }

    /// The floor and every row of `(database_id, tenant_id)` past
    /// `after_index`, read in one transaction.
    pub fn collection_purges_after(
        &self,
        database_id: u64,
        tenant_id: u64,
        after_index: u64,
    ) -> crate::Result<PurgeLogTail> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("purge log read txn", e))?;
        let retention_floor = match txn.open_table(COLLECTION_PURGE_FLOORS) {
            Ok(table) => table
                .get((database_id, tenant_id))
                .map_err(|e| catalog_err("read purge floor", e))?
                .map_or(0, |v| v.value()),
            Err(TableError::TableDoesNotExist(_)) => 0,
            Err(e) => return Err(catalog_err("open purge floors", e)),
        };
        let log = match txn.open_table(COLLECTION_PURGE_LOG) {
            Ok(table) => table,
            Err(TableError::TableDoesNotExist(_)) => {
                return Ok(PurgeLogTail {
                    retention_floor,
                    purges: Vec::new(),
                });
            }
            Err(e) => return Err(catalog_err("open purge log", e)),
        };
        let Some(start) = after_index.checked_add(1) else {
            return Ok(PurgeLogTail {
                retention_floor,
                purges: Vec::new(),
            });
        };
        let mut purges = Vec::new();
        for row in log
            .range((database_id, tenant_id, start, "")..)
            .map_err(|e| catalog_err("range purge log", e))?
        {
            let (key, value) = row.map_err(|e| catalog_err("read purge log", e))?;
            let (db, tenant, purge_index, name) = key.value();
            if (db, tenant) != (database_id, tenant_id) {
                break;
            }
            purges.push(CollectionPurge {
                database_id: db,
                tenant_id: tenant,
                purge_index,
                name: name.to_string(),
                record: zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("decode purge record", e))?,
            });
        }
        Ok(PurgeLogTail {
            retention_floor,
            purges,
        })
    }

    /// The newest purge-log row of `name` in `(database_id, tenant_id)`.
    pub fn latest_collection_purge(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<CollectionPurge>> {
        Ok(self
            .collection_purges_after(database_id, tenant_id, 0)?
            .purges
            .into_iter()
            .rfind(|purge| purge.name == name))
    }

    /// Remove every purge-log row and floor of `database_id`: the database
    /// is gone, so no client syncs against it again.
    pub fn delete_collection_purge_log(&self, database_id: u64) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("purge log delete txn", e))?;
        {
            let mut log = txn
                .open_table(COLLECTION_PURGE_LOG)
                .map_err(|e| catalog_err("open purge log", e))?;
            log.retain(|(db, _, _, _), _| db != database_id)
                .map_err(|e| catalog_err("delete purge log rows", e))?;
            let mut floors = txn
                .open_table(COLLECTION_PURGE_FLOORS)
                .map_err(|e| catalog_err("open purge floors", e))?;
            floors
                .retain(|(db, _), _| db != database_id)
                .map_err(|e| catalog_err("delete purge floors", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("purge log delete commit", e))
    }
}

#[cfg(test)]
#[path = "collection_purge_log_tests.rs"]
pub(crate) mod tests;
