// SPDX-License-Identifier: BUSL-1.1

//! Document-level operations on the versioned document table.

use nodedb_types::StorageKey;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::history_bytes::{
    VersionedDelta, apply_versioned_delta, insert_versioned_counted, remove_versioned_counted,
};
use super::key::{doc_prefix, doc_prefix_end, versioned_doc_key};
use super::value::{
    TAG_GDPR_ERASED, TAG_LIVE, TAG_TOMBSTONE, VersionedPut, decode_value, encode_value,
};
use super::visible::{RowRef, visible_body, visible_version};
use crate::engine::sparse::btree::{SparseEngine, redb_err};

/// One row of an audit-log (`AS OF SYSTEM TIME NULL`) scan: a single
/// system-time version of a document plus the temporal coordinates read from
/// the row's real stored envelope. `valid_from_ms` / `valid_until_ms` carry the
/// raw envelope sentinels (`i64::MIN` / `i64::MAX` when unbounded) so the
/// handler can surface them uniformly across engines.
///
/// A delete version repeats the body of the live version it closes under an
/// empty valid interval (`valid_from_ms = valid_until_ms = i64::MIN`), the
/// convention a bitemporal columnar tombstone follows.
pub struct VersionedRow {
    pub doc_id: StorageKey,
    /// The version's system-time ordinal.
    pub system_from: i64,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
    pub body: Vec<u8>,
    /// The version deletes the document.
    pub deleted: bool,
}

/// The document table. Every document collection keeps every version of
/// every row here, bitemporal or not. Keys carry the leading
/// `{database_id}:` component.
pub(crate) const DOCUMENTS_VERSIONED: TableDefinition<&str, &[u8]> =
    TableDefinition::new("documents_versioned");

impl SparseEngine {
    /// Bootstrap: ensure the versioned document table exists. Called by
    /// `open()` alongside [`super::index::ensure_indexes_versioned_table`].
    pub(in crate::engine::sparse) fn ensure_documents_versioned_table(&self) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let _ = txn
                .open_table(DOCUMENTS_VERSIONED)
                .map_err(|e| redb_err("open documents_versioned", e))?;
        }
        txn.commit().map_err(|e| redb_err("commit", e))?;
        self.ensure_history_bytes_table()
    }

    /// Append one version in its own write transaction.
    pub fn versioned_put(&self, p: VersionedPut<'_>) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        self.versioned_put_in_txn(&txn, p)?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }

    /// Append one version inside a caller-owned write transaction. Composite
    /// write paths (PointPut / UPSERT / UPDATE) use it so the document, its
    /// index entries and the current-state side effects (stats, text, vector,
    /// spatial indexes, document cache) commit atomically. A version at an
    /// existing `sys_from` is replaced.
    pub fn versioned_put_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        p: VersionedPut<'_>,
    ) -> crate::Result<()> {
        let key = versioned_doc_key(p.database_id, p.tenant, p.coll, p.doc_id, p.sys_from);
        let val = encode_value(TAG_LIVE, p.valid_from_ms, p.valid_until_ms, p.body);
        let mut t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let mut delta = VersionedDelta::default();
        insert_versioned_counted(&mut t, &key, &val, &mut delta)?;
        apply_versioned_delta(txn, delta)
    }

    /// Append a tombstone version in its own write transaction.
    pub fn versioned_tombstone(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        self.versioned_tombstone_in_txn(&txn, database_id, tenant, coll, doc_id, sys_from)?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }

    /// `versioned_tombstone` inside a caller-owned write transaction.
    pub fn versioned_tombstone_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<()> {
        let key = versioned_doc_key(database_id, tenant, coll, doc_id, sys_from);
        let val = encode_value(TAG_TOMBSTONE, 0, 0, &[]);
        let mut t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let mut delta = VersionedDelta::default();
        insert_versioned_counted(&mut t, &key, &val, &mut delta)?;
        apply_versioned_delta(txn, delta)
    }

    /// Physically remove one version's redb entry inside a caller-owned
    /// write transaction. Unlike [`Self::versioned_tombstone_in_txn`] (which
    /// appends a tombstone marker version), this deletes the entry at
    /// `sys_from` outright. Used by the transaction-rollback path to
    /// undo a `versioned_put_in_txn` that must not survive an aborted
    /// transaction. Removing a non-existent key is a no-op.
    pub fn versioned_remove_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<()> {
        let key = versioned_doc_key(database_id, tenant, coll, doc_id, sys_from);
        let mut t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let mut delta = VersionedDelta::default();
        remove_versioned_counted(&mut t, &key, &mut delta)?;
        apply_versioned_delta(txn, delta)
    }

    /// Check whether the current-state version of `doc_id` is live (not
    /// tombstoned, not GDPR-erased, and at least one version exists) inside a
    /// caller-owned write transaction, so it sees the versions `txn` staged.
    /// PointInsert enforces primary-key uniqueness through it, linearizably
    /// with the version it appends.
    pub fn versioned_exists_current_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<bool> {
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        match visible_version(&t, row, None)? {
            Some((_, guard)) => Ok(decode_value(guard.value())?.is_live()),
            None => Ok(false),
        }
    }

    /// GDPR erasure: replace the body of every existing version for a
    /// doc_id with an empty body tagged `0xFE`. Preserves history
    /// structure (so AS-OF queries still see the doc existed) but removes
    /// personal data.
    pub fn versioned_gdpr_erase(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<usize> {
        let lo = doc_prefix(database_id, tenant, coll, doc_id);
        let hi = doc_prefix_end(database_id, tenant, coll, doc_id);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        let mut replaced = 0;
        let mut delta = VersionedDelta::default();
        {
            let mut t = txn
                .open_table(DOCUMENTS_VERSIONED)
                .map_err(|e| redb_err("open table", e))?;
            let keys: Vec<String> = t
                .range(lo.as_str()..hi.as_str())
                .map_err(|e| redb_err("range", e))?
                .map(|r| r.map(|(k, _)| k.value().to_string()))
                .collect::<Result<_, _>>()
                .map_err(|e| redb_err("entry", e))?;
            let erased = encode_value(TAG_GDPR_ERASED, 0, 0, &[]);
            for k in keys {
                insert_versioned_counted(&mut t, &k, &erased, &mut delta)?;
                replaced += 1;
            }
        }
        apply_versioned_delta(&txn, delta)?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(replaced)
    }

    /// The body of `doc_id` visible at `sys_cutoff` (`None` = current).
    ///
    /// Without `valid_at_ms` this is one reverse seek: the newest version at
    /// or below the cut decides, and a tombstone or an erasure hides the row.
    /// With `valid_at_ms` the read walks back from that version to the newest
    /// live one whose valid interval holds `valid_at_ms`. A tombstone or an
    /// erasure on the way hides the row.
    pub fn versioned_get_as_of(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
        sys_cutoff: Option<i64>,
        valid_at_ms: Option<i64>,
    ) -> crate::Result<Option<Vec<u8>>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        let Some(vt) = valid_at_ms else {
            return Ok(visible_body(&t, row, sys_cutoff)?.map(|(_, body)| body));
        };
        let lo = doc_prefix(database_id, tenant, coll, doc_id);
        let hi = match sys_cutoff {
            Some(cutoff) => versioned_doc_key(database_id, tenant, coll, doc_id, cutoff),
            None => doc_prefix_end(database_id, tenant, coll, doc_id),
        };
        let range = match sys_cutoff {
            Some(_) => t.range(lo.as_str()..=hi.as_str()),
            None => t.range(lo.as_str()..hi.as_str()),
        }
        .map_err(|e| redb_err("range", e))?;
        for entry in range.rev() {
            let (_key, value) = entry.map_err(|e| redb_err("entry", e))?;
            let decoded = decode_value(value.value())?;
            if !decoded.is_live() {
                return Ok(None);
            }
            if vt >= decoded.valid_from_ms && vt < decoded.valid_until_ms {
                return Ok(Some(decoded.body.to_vec()));
            }
        }
        Ok(None)
    }

    /// The current body of `doc_id`: one reverse seek.
    pub fn versioned_get_current(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        Ok(self
            .versioned_get_current_with_sys_from(database_id, tenant, coll, doc_id)?
            .map(|(_, body)| body))
    }

    /// The current body of `doc_id` with the system-time ordinal of the
    /// version that holds it. One reverse seek.
    pub fn versioned_get_current_with_sys_from(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<(i64, Vec<u8>)>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        visible_body(
            &t,
            RowRef {
                database_id,
                tenant,
                coll,
                doc_id,
            },
            None,
        )
    }

    /// Visit every version of every row of `coll`, in row order and, within
    /// a row, in ascending system time. A live version hands over its body.
    /// A tombstone or an erasure hands over `None`. A visit error ends the
    /// scan and is returned.
    pub fn versioned_for_each_version(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        mut visit: impl FnMut(&StorageKey, i64, Option<&[u8]>) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = super::version_walk::open_documents(&txn)?;
        super::version_walk::for_each_collection_version(
            &table,
            database_id,
            tenant,
            coll,
            &mut visit,
        )
    }

    /// [`Self::versioned_get_current`] read inside `txn`, so it sees the
    /// versions `txn` staged. The newest version decides: a tombstone or an
    /// erasure hides the row.
    pub fn versioned_get_current_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        Ok(self
            .versioned_get_current_with_sys_from_in_txn(txn, database_id, tenant, coll, doc_id)?
            .map(|(_, body)| body))
    }

    /// [`Self::versioned_get_current_with_sys_from`] read inside `txn`, so it
    /// sees the versions `txn` staged. A tombstone or an erasure hides the row.
    pub fn versioned_get_current_with_sys_from_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<(i64, Vec<u8>)>> {
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        visible_body(
            &t,
            RowRef {
                database_id,
                tenant,
                coll,
                doc_id,
            },
            None,
        )
    }

    /// Read the newest version key in the caller's transaction, including pending tombstones and erasures.
    pub fn versioned_latest_sys_from_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<i64>> {
        let table = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|error| redb_err("open table", error))?;
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        Ok(visible_version(&table, row, None)?.map(|(sys_from, _)| sys_from))
    }

    /// The system-time ordinal of the newest stored version of `doc_id`,
    /// live or not. `None` when the row has no version.
    pub fn versioned_latest_sys_from(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) -> crate::Result<Option<i64>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let row = RowRef {
            database_id,
            tenant,
            coll,
            doc_id,
        };
        Ok(visible_version(&t, row, None)?.map(|(sys_from, _)| sys_from))
    }
}

#[cfg(test)]
impl SparseEngine {
    /// Store a version of the row that does not decode, as corruption does.
    pub(crate) fn corrupt_current_version_for_test(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
        doc_id: &StorageKey,
    ) {
        let txn = self.db.begin_write().expect("write txn");
        {
            let mut table = txn.open_table(DOCUMENTS_VERSIONED).expect("open table");
            let key = versioned_doc_key(database_id, tenant, coll, doc_id, 1);
            table
                .insert(key.as_str(), b"short".as_slice())
                .expect("insert");
        }
        txn.commit().expect("commit");
    }
}

#[cfg(test)]
#[path = "doc_tests.rs"]
mod tests;
