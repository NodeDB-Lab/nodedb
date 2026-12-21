// SPDX-License-Identifier: BUSL-1.1

//! History purge and hard drops for the versioned document / index tables.
//!
//! The purge at ordinal `horizon` removes every version no read at or above
//! the horizon can see: a version whose successor's `sys_from <= horizon`,
//! and a tombstone at or below the horizon with nothing after it. The
//! version visible at the horizon always stays, so every `AS OF` read at or
//! above the horizon answers as before the purge. The audit-retention purge
//! of a `bitemporal=true` collection runs the same rule at its retention
//! cutoff.

use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::doc::DOCUMENTS_VERSIONED;
use super::history_bytes::{
    VersionedDelta, apply_versioned_delta, remove_all_in_range_counted, remove_reclaimable_counted,
};
use super::index::INDEXES_VERSIONED;
use super::key::{coll_prefix, coll_prefix_end};
use super::value::TAG_TOMBSTONE;
use crate::engine::sparse::btree::{KeyedTable, SparseEngine, invalid_storage_key_err, redb_err};

impl SparseEngine {
    /// Hard-drop **every** version of every document + secondary-index entry
    /// for a single `(database_id, tenant, coll)` from the versioned tables.
    ///
    /// This is the DROP-collection counterpart to
    /// [`Self::purge_document_versions_below`]: where the purge keeps the
    /// version visible at its horizon, this path removes the entire
    /// collection prefix unconditionally. Without it, a DROP + re-CREATE
    /// under the same name reuses the same key prefix and the old history
    /// resurrects.
    ///
    /// Returns `(doc_versions_removed, index_versions_removed)`.
    pub fn delete_all_versioned_for_collection(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
    ) -> crate::Result<(usize, usize)> {
        let lo = coll_prefix(database_id, tenant, coll);
        let hi = coll_prefix_end(database_id, tenant, coll);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn versioned drop", e))?;
        self.delete_all_versioned_in_range(txn, &lo, &hi)
    }

    /// [`Self::delete_all_versioned_for_collection`] that also removes the
    /// collection's maintained index set in the same transaction, so no
    /// commit keeps a maintained path whose entries left. A dropped
    /// collection takes this, and so does a snapshot install's clear, whose
    /// snapshot carries the set that replaces it.
    pub fn drop_all_versioned_for_collection(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
    ) -> crate::Result<(usize, usize)> {
        let lo = coll_prefix(database_id, tenant, coll);
        let hi = coll_prefix_end(database_id, tenant, coll);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn versioned drop", e))?;
        self.remove_maintained_indexes_in_txn(&txn, database_id, tenant, coll)?;
        self.delete_all_versioned_in_range(txn, &lo, &hi)
    }

    /// Range-delete every row of both versioned tables within `[lo, hi)`.
    /// Keys are collected first (redb's range iterator borrows the table
    /// immutably) then removed under `txn`, which this call commits, so the
    /// document and index purges commit atomically.
    fn delete_all_versioned_in_range(
        &self,
        txn: redb::WriteTransaction,
        lo: &str,
        hi: &str,
    ) -> crate::Result<(usize, usize)> {
        let docs_removed;
        let idx_removed;
        let mut delta = VersionedDelta::default();
        {
            let mut docs = txn
                .open_table(DOCUMENTS_VERSIONED)
                .map_err(|e| redb_err("open docs versioned drop", e))?;
            docs_removed = remove_all_in_range_counted(&mut docs, lo, hi, &mut delta)?;

            let mut idx = txn
                .open_table(INDEXES_VERSIONED)
                .map_err(|e| redb_err("open idx versioned drop", e))?;
            idx_removed = remove_all_in_range_counted(&mut idx, lo, hi, &mut delta)?;
        }
        apply_versioned_delta(&txn, delta)?;
        txn.commit()
            .map_err(|e| redb_err("commit versioned drop", e))?;
        Ok((docs_removed, idx_removed))
    }

    /// Audit-retention purge of `(tenant, coll)`. `cutoff_system_ms` is the
    /// retention horizon in milliseconds. It converts to the last ordinal of
    /// that millisecond, as the edge store's purge converts it, and the purge
    /// runs [`Self::purge_document_versions_below`] at that ordinal. Returns
    /// `(doc_versions_deleted, index_entries_deleted)`.
    pub fn purge_superseded_document_versions(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        cutoff_system_ms: i64,
    ) -> crate::Result<(usize, usize)> {
        let horizon = nodedb_types::ms_to_ordinal_upper(cutoff_system_ms);
        self.purge_document_versions_below(database_id, tenant, coll, horizon)
    }

    /// Remove every document version and index entry of `(tenant, coll)`
    /// that no read at or above `horizon` can see.
    ///
    /// A version goes when its successor's `sys_from <= horizon`. The
    /// version visible at the horizon always stays. A tombstone at or below
    /// the horizon with nothing after it goes too, and its row leaves the
    /// table entirely. Returns `(doc_versions_deleted,
    /// index_entries_deleted)`.
    pub fn purge_document_versions_below(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        horizon: i64,
    ) -> crate::Result<(usize, usize)> {
        let lo = coll_prefix(database_id, tenant, coll);
        let hi = coll_prefix_end(database_id, tenant, coll);
        let doc_victims = self.collect_victims(DOCUMENTS_VERSIONED, &lo, &hi, horizon, coll)?;
        let idx_victims = self.collect_victims(INDEXES_VERSIONED, &lo, &hi, horizon, coll)?;

        if doc_victims.is_empty() && idx_victims.is_empty() {
            return Ok((0, 0));
        }

        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn purge", e))?;
        let mut delta = VersionedDelta::default();
        {
            let mut docs = txn
                .open_table(DOCUMENTS_VERSIONED)
                .map_err(|e| redb_err("open docs purge", e))?;
            for k in &doc_victims {
                remove_reclaimable_counted(&mut docs, k, &mut delta)?;
            }
            let mut idx = txn
                .open_table(INDEXES_VERSIONED)
                .map_err(|e| redb_err("open idx purge", e))?;
            for k in &idx_victims {
                remove_reclaimable_counted(&mut idx, k, &mut delta)?;
            }
        }
        apply_versioned_delta(&txn, delta)?;
        txn.commit().map_err(|e| redb_err("commit purge", e))?;
        Ok((doc_victims.len(), idx_victims.len()))
    }

    /// The keys of `table_def` in `[lo, hi)` that the purge rule at
    /// `horizon` removes. Both versioned tables key a version as
    /// `{base}\x00{sys_from:020}` and lead its value with the tag byte, so
    /// one walk serves both. Only the tag byte is read.
    fn collect_victims(
        &self,
        table_def: TableDefinition<'static, &'static str, &'static [u8]>,
        lo: &str,
        hi: &str,
        horizon: i64,
        coll: &str,
    ) -> crate::Result<Vec<String>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("read txn purge", e))?;
        let t = txn
            .open_table(table_def)
            .map_err(|e| redb_err("open table purge", e))?;
        let range = t.range(lo..hi).map_err(|e| redb_err("range purge", e))?;

        let mut victims: Vec<String> = Vec::new();
        // The previous version of the row being walked: its key, its
        // `sys_from`, and whether it is a tombstone.
        let mut pending: Option<PendingVersion> = None;
        for r in range {
            let (k, v) = r.map_err(|e| redb_err("entry purge", e))?;
            let key = k.value();
            let invalid = || invalid_storage_key_err(KeyedTable::DocumentsVersioned, coll, key);
            let (base, suffix) = key.rsplit_once('\x00').ok_or_else(invalid)?;
            let sys_from = suffix.parse::<i64>().map_err(|_| invalid())?;
            let tombstone = v.value().first().copied().ok_or_else(invalid)? == TAG_TOMBSTONE;
            if let Some(prev) = pending.take() {
                let superseded = prev.base_len == base.len()
                    && prev.key.as_bytes()[..prev.base_len] == *base.as_bytes();
                if superseded {
                    if sys_from <= horizon {
                        victims.push(prev.key);
                    }
                } else if prev.terminal_victim(horizon) {
                    victims.push(prev.key);
                }
            }
            pending = Some(PendingVersion {
                key: key.to_string(),
                base_len: base.len(),
                sys_from,
                tombstone,
            });
        }
        if let Some(prev) = pending
            && prev.terminal_victim(horizon)
        {
            victims.push(prev.key);
        }
        Ok(victims)
    }
}

/// The last version the purge walk read.
struct PendingVersion {
    key: String,
    /// Length of the key's `{base}` part, before `\x00`.
    base_len: usize,
    sys_from: i64,
    tombstone: bool,
}

impl PendingVersion {
    /// Whether this version, the newest of its row, goes: a tombstone at or
    /// below the horizon.
    fn terminal_victim(&self, horizon: i64) -> bool {
        self.tombstone && self.sys_from <= horizon
    }
}

#[cfg(test)]
#[path = "purge_tests.rs"]
mod tests;
