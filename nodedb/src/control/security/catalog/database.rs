// SPDX-License-Identifier: BUSL-1.1

//! Database catalog ops for `_system.databases`, `_system.databases_by_name`,
//! and `_system.database_hwm`.
//!
//! Every method that modifies both the forward (`DATABASES`) and reverse
//! (`DATABASES_BY_NAME`) tables does so in a single redb write txn so the
//! two directions can never drift.

use nodedb_types::DatabaseId;
use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};

use super::database_types::DatabaseDescriptor;
use super::types::{DATABASE_HWM, DATABASES, DATABASES_BY_NAME, SystemCatalog, catalog_err};

/// Outcome of applying a conflict-checked database descriptor write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseWrite {
    /// Descriptor written to both forward and reverse tables.
    Written,
    /// Descriptor already existed with identical serialized bytes.
    Unchanged,
    /// Another database already owns the target name.
    Conflict { detail: String },
}

/// Row key of the highest issued database id.
const HWM_KEY: &str = "global";

/// Row key of the highest metadata log index whose `DatabaseIdReserve` is
/// folded into the hwm. Replay skips every reservation at or below it.
const RESERVE_INDEX_KEY: &str = "reserve_index";

impl SystemCatalog {
    // ── database_hwm ──────────────────────────────────────────────────────

    /// Persist the database allocator high-watermark.
    pub fn put_database_hwm(&self, hwm: u64) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("database_hwm write txn", e))?;
        {
            let mut table = txn
                .open_table(DATABASE_HWM)
                .map_err(|e| catalog_err("open database_hwm", e))?;
            table
                .insert(HWM_KEY, hwm)
                .map_err(|e| catalog_err("insert database_hwm", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("database_hwm commit", e))
    }

    /// Persist the hwm and the applied-reservation cursor in one write txn.
    /// A crash between two separate writes makes the next replay count
    /// a reservation twice or skip it.
    pub fn put_database_reserve_state(&self, hwm: u64, reserve_index: u64) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("database_reserve_state write txn", e))?;
        {
            let mut table = txn
                .open_table(DATABASE_HWM)
                .map_err(|e| catalog_err("open database_hwm", e))?;
            table
                .insert(HWM_KEY, hwm)
                .map_err(|e| catalog_err("insert database_hwm", e))?;
            table
                .insert(RESERVE_INDEX_KEY, reserve_index)
                .map_err(|e| catalog_err("insert database reserve_index", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("database_reserve_state commit", e))
    }

    /// Load the persisted database hwm, or `0` if none recorded yet.
    pub fn get_database_hwm(&self) -> crate::Result<u64> {
        self.get_database_hwm_row(HWM_KEY)
    }

    /// Load the applied-reservation cursor, or `0` if none recorded yet.
    pub fn get_database_reserve_index(&self) -> crate::Result<u64> {
        self.get_database_hwm_row(RESERVE_INDEX_KEY)
    }

    fn get_database_hwm_row(&self, key: &str) -> crate::Result<u64> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("database_hwm read txn", e))?;
        let table = txn
            .open_table(DATABASE_HWM)
            .map_err(|e| catalog_err("open database_hwm", e))?;
        match table
            .get(key)
            .map_err(|e| catalog_err("get database_hwm", e))?
        {
            Some(v) => Ok(v.value()),
            None => Ok(0),
        }
    }

    // ── databases + databases_by_name ──────────────────────────────────────

    /// Insert or update a database descriptor, refusing when another database
    /// already holds `descriptor.name` instead of overwriting the reverse index.
    pub fn try_put_database(
        &self,
        descriptor: &DatabaseDescriptor,
    ) -> crate::Result<DatabaseWrite> {
        let bytes = zerompk::to_msgpack_vec(descriptor)
            .map_err(|e| catalog_err("serialize DatabaseDescriptor", e))?;
        let db_id = descriptor.id.as_u64();

        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("databases write txn", e))?;
        {
            let existing_by_name = {
                let rev = txn
                    .open_table(DATABASES_BY_NAME)
                    .map_err(|e| catalog_err("open databases_by_name for conflict check", e))?;
                rev.get(descriptor.name.as_str())
                    .map_err(|e| catalog_err("get databases_by_name for conflict check", e))?
                    .map(|v| v.value())
            };
            if let Some(existing_id) = existing_by_name
                && existing_id != db_id
            {
                return Ok(DatabaseWrite::Conflict {
                    detail: format!(
                        "database name '{}' already exists (database {existing_id})",
                        descriptor.name
                    ),
                });
            }

            let old_name: Option<String> = {
                let read_table = txn
                    .open_table(DATABASES)
                    .map_err(|e| catalog_err("open databases for old-name read", e))?;
                if let Some(existing) = read_table
                    .get(db_id)
                    .map_err(|e| catalog_err("get databases for old-name read", e))?
                {
                    if existing.value() == bytes.as_slice() && existing_by_name == Some(db_id) {
                        return Ok(DatabaseWrite::Unchanged);
                    }
                    let existing_desc: DatabaseDescriptor = zerompk::from_msgpack(existing.value())
                        .map_err(|e| catalog_err("deser old DatabaseDescriptor", e))?;
                    (existing_desc.name != descriptor.name).then_some(existing_desc.name)
                } else {
                    None
                }
            };

            let mut fwd = txn
                .open_table(DATABASES)
                .map_err(|e| catalog_err("open databases fwd", e))?;
            fwd.insert(db_id, bytes.as_slice())
                .map_err(|e| catalog_err("insert databases", e))?;

            let mut rev = txn
                .open_table(DATABASES_BY_NAME)
                .map_err(|e| catalog_err("open databases_by_name", e))?;
            if let Some(old) = old_name {
                rev.remove(old.as_str())
                    .map_err(|e| catalog_err("remove stale databases_by_name", e))?;
            }
            rev.insert(descriptor.name.as_str(), db_id)
                .map_err(|e| catalog_err("insert databases_by_name", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("databases commit", e))?;
        Ok(DatabaseWrite::Written)
    }

    /// Insert or overwrite a database descriptor. Writes both the forward
    /// (`DATABASES`) and reverse (`DATABASES_BY_NAME`) rows in one txn.
    ///
    /// When renaming (calling with a descriptor whose `name` has changed),
    /// the old name's reverse row is removed inside the same txn.
    pub fn put_database(&self, descriptor: &DatabaseDescriptor) -> crate::Result<()> {
        let bytes = zerompk::to_msgpack_vec(descriptor)
            .map_err(|e| catalog_err("serialize DatabaseDescriptor", e))?;
        let db_id = descriptor.id.as_u64();

        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("databases write txn", e))?;
        {
            // Read the old name (if any) to remove the stale reverse row.
            let old_name: Option<String> = {
                let read_table = txn
                    .open_table(DATABASES)
                    .map_err(|e| catalog_err("open databases for old-name read", e))?;
                if let Some(existing) = read_table
                    .get(db_id)
                    .map_err(|e| catalog_err("get databases for old-name read", e))?
                {
                    let existing_desc: DatabaseDescriptor = zerompk::from_msgpack(existing.value())
                        .map_err(|e| catalog_err("deser old DatabaseDescriptor", e))?;
                    if existing_desc.name != descriptor.name {
                        Some(existing_desc.name)
                    } else {
                        None
                    }
                } else {
                    None
                }
            };

            let mut fwd = txn
                .open_table(DATABASES)
                .map_err(|e| catalog_err("open databases fwd", e))?;
            fwd.insert(db_id, bytes.as_slice())
                .map_err(|e| catalog_err("insert databases", e))?;

            let mut rev = txn
                .open_table(DATABASES_BY_NAME)
                .map_err(|e| catalog_err("open databases_by_name", e))?;
            // Remove stale reverse row if name changed.
            if let Some(old) = old_name {
                rev.remove(old.as_str())
                    .map_err(|e| catalog_err("remove stale databases_by_name", e))?;
            }
            rev.insert(descriptor.name.as_str(), db_id)
                .map_err(|e| catalog_err("insert databases_by_name", e))?;
        }
        txn.commit().map_err(|e| catalog_err("databases commit", e))
    }

    /// Get a database descriptor by id. Returns `None` if not found.
    pub fn get_database(&self, id: DatabaseId) -> crate::Result<Option<DatabaseDescriptor>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("databases read txn", e))?;
        let table = txn
            .open_table(DATABASES)
            .map_err(|e| catalog_err("open databases", e))?;
        match table
            .get(id.as_u64())
            .map_err(|e| catalog_err("get databases", e))?
        {
            Some(v) => {
                let desc: DatabaseDescriptor = zerompk::from_msgpack(v.value())
                    .map_err(|e| catalog_err("deser DatabaseDescriptor", e))?;
                Ok(Some(desc))
            }
            None => Ok(None),
        }
    }

    /// Resolve a database name to its `DatabaseId`. Returns `None` if
    /// no database with that name exists.
    pub fn get_database_id_by_name(&self, name: &str) -> crate::Result<Option<DatabaseId>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("databases_by_name read txn", e))?;
        let table = txn
            .open_table(DATABASES_BY_NAME)
            .map_err(|e| catalog_err("open databases_by_name", e))?;
        match table
            .get(name)
            .map_err(|e| catalog_err("get databases_by_name", e))?
        {
            Some(v) => Ok(Some(DatabaseId::new(v.value()))),
            None => Ok(None),
        }
    }

    /// Resolve a database id to its name. Returns `None` if not found.
    pub fn get_database_name_by_id(&self, id: DatabaseId) -> crate::Result<Option<String>> {
        match self.get_database(id)? {
            Some(desc) => Ok(Some(desc.name)),
            None => Ok(None),
        }
    }

    /// Remove a database descriptor and its reverse-lookup row.
    /// Idempotent: removing a missing database succeeds silently.
    pub fn delete_database(&self, id: DatabaseId) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("databases delete txn", e))?;
        {
            let mut fwd = txn
                .open_table(DATABASES)
                .map_err(|e| catalog_err("open databases for delete", e))?;
            let removed = fwd
                .remove(id.as_u64())
                .map_err(|e| catalog_err("remove databases", e))?;
            if let Some(v) = removed {
                let desc: DatabaseDescriptor = zerompk::from_msgpack(v.value())
                    .map_err(|e| catalog_err("deser databases for delete", e))?;
                let mut rev = txn
                    .open_table(DATABASES_BY_NAME)
                    .map_err(|e| catalog_err("open databases_by_name for delete", e))?;
                rev.remove(desc.name.as_str())
                    .map_err(|e| catalog_err("remove databases_by_name", e))?;
            }
        }
        txn.commit()
            .map_err(|e| catalog_err("databases delete commit", e))
    }

    /// Return `true` if the `_system.databases` table is empty. Used by
    /// the bootstrap path to decide whether to insert `DatabaseId(0) = "default"`.
    pub fn databases_is_empty(&self) -> crate::Result<bool> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("databases_is_empty read txn", e))?;
        let table = txn
            .open_table(DATABASES)
            .map_err(|e| catalog_err("open databases_is_empty", e))?;
        let empty = table
            .is_empty()
            .map_err(|e| catalog_err("databases is_empty", e))?;
        Ok(empty)
    }

    /// Bootstrap: if `_system.databases` is empty, insert `DatabaseId(0) = "default"`.
    /// Idempotent: if already populated, this is a no-op.
    pub fn bootstrap_default_database(&self) -> crate::Result<()> {
        if !self.databases_is_empty()? {
            return Ok(());
        }
        self.put_database(&DatabaseDescriptor::default_db())
    }

    /// List all databases. Used by `SHOW DATABASES` and migration.
    pub fn list_databases(&self) -> crate::Result<Vec<DatabaseDescriptor>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_databases read txn", e))?;
        list_databases_in(&txn)
    }
}

/// Body of [`SystemCatalog::list_databases`], over an already-open read
/// transaction so the read-only catalog handle can reuse it verbatim.
pub(super) fn list_databases_in(
    txn: &redb::ReadTransaction,
) -> crate::Result<Vec<DatabaseDescriptor>> {
    let table = txn
        .open_table(DATABASES)
        .map_err(|e| catalog_err("open databases list", e))?;
    let mut out = Vec::new();
    let iter = table.iter().map_err(|e| catalog_err("iter databases", e))?;
    for row in iter {
        let (_, v) = row.map_err(|e| catalog_err("iter databases row", e))?;
        let desc: DatabaseDescriptor = zerompk::from_msgpack(v.value())
            .map_err(|e| catalog_err("deser list_databases row", e))?;
        out.push(desc);
    }
    Ok(out)
}

#[cfg(test)]
#[path = "database_tests.rs"]
mod tests;
