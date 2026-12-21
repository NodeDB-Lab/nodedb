// SPDX-License-Identifier: BUSL-1.1

//! Current-state document reads and writes over the versioned document
//! table.
//!
//! The versioned table is the only document store. A write appends a
//! version at the system-time ordinal the caller stamps, with an unbounded
//! valid interval. A delete appends a tombstone. A read sees the newest
//! version. Superseded versions stay until purge.

use nodedb_types::StorageKey;
use redb::{ReadableDatabase, ReadableTable, WriteTransaction};
use tracing::debug;

use super::engine::SparseEngine;
use super::tables::redb_err;
use crate::engine::sparse::btree_versioned::doc::DOCUMENTS_VERSIONED;
use crate::engine::sparse::btree_versioned::history_bytes::{
    VersionedDelta, apply_versioned_delta, insert_versioned_counted,
};
use crate::engine::sparse::btree_versioned::key::{
    coll_prefix, coll_prefix_end, versioned_doc_key,
};
use crate::engine::sparse::btree_versioned::value::{
    TAG_LIVE, TAG_TOMBSTONE, decode_value, encode_value,
};
use crate::engine::sparse::btree_versioned::visible::{RowRef, visible_body, visible_version};

impl SparseEngine {
    /// Append a live version of `document_id` at `sys_from`, in its own
    /// write transaction.
    ///
    /// Returns the prior current body, or `None` when the row had none.
    /// Callers thread the prior value into Event Plane emission so the
    /// `WriteOp` tag (Insert vs Update) reflects the actual mutation.
    pub fn put(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        value: &[u8],
        sys_from: i64,
    ) -> crate::Result<Option<Vec<u8>>> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        let mut delta = VersionedDelta::default();
        let prior = {
            let mut table = txn
                .open_table(DOCUMENTS_VERSIONED)
                .map_err(|e| redb_err("open table", e))?;
            let row = RowRef {
                database_id,
                tenant: tenant_id,
                coll: collection,
                doc_id: document_id,
            };
            let prior = visible_body(&table, row, None)?.map(|(_, body)| body);
            let key = versioned_doc_key(database_id, tenant_id, collection, document_id, sys_from);
            let val = encode_value(TAG_LIVE, i64::MIN, i64::MAX, value);
            insert_versioned_counted(&mut table, &key, &val, &mut delta)?;
            prior
        };
        apply_versioned_delta(&txn, delta)?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        debug!(collection, %document_id, sys_from, len = value.len(), "document put");
        Ok(prior)
    }

    /// Whether `document_id` has a live current version, read through the
    /// caller's write transaction so the probe is linearizable with the
    /// version the caller appends next. INSERT-with-unique-PK uses it.
    pub fn exists_in_txn(
        &self,
        txn: &WriteTransaction,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> crate::Result<bool> {
        self.versioned_exists_current_in_txn(txn, database_id, tenant_id, collection, document_id)
    }

    /// The current body of `document_id`, read through the caller's write
    /// transaction so it sees that transaction's uncommitted versions.
    ///
    /// A read-modify-write that runs more than once against the same row
    /// inside one transaction (a derived running total accumulating two
    /// deltas, for instance) reads this way. A committed read would hand the
    /// second pass the pre-write value.
    pub fn get_in_txn(
        &self,
        txn: &WriteTransaction,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.versioned_get_current_in_txn(txn, database_id, tenant_id, collection, document_id)
    }

    /// The current body of `document_id`: one reverse seek.
    pub fn get(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
    ) -> crate::Result<Option<Vec<u8>>> {
        self.versioned_get_current(database_id, tenant_id, collection, document_id)
    }

    /// Bytes every stored version of `(tenant_id, collection)` holds,
    /// superseded versions and tombstones included: the history the
    /// collection keeps on disk. O(N) in stored versions. redb key overhead
    /// and secondary-index bytes are not counted. Feeds the
    /// `_system.dropped_collections.size_bytes_estimate` column.
    ///
    /// `Err` when the table does not read.
    pub fn approx_bytes_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<u64> {
        let lo = coll_prefix(database_id, tenant_id, collection);
        let hi = coll_prefix_end(database_id, tenant_id, collection);
        let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = read_txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let mut total: u64 = 0;
        for entry in table
            .range(lo.as_str()..hi.as_str())
            .map_err(|e| redb_err("range", e))?
        {
            let (key, value) = entry.map_err(|e| redb_err("entry", e))?;
            total = total
                .saturating_add(key.value().len() as u64)
                .saturating_add(value.value().len() as u64);
        }
        Ok(total)
    }

    /// Append a tombstone for `document_id` at `sys_from`, in its own write
    /// transaction, when the row has a live current version.
    ///
    /// Returns the prior current body when the row was live, or `None` when
    /// nothing matched (no tombstone is written then). The Event Plane takes
    /// the prior bytes as the delete event's `old_value`.
    pub fn delete(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<Option<Vec<u8>>> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        let prior = self.delete_in_txn(
            &txn,
            database_id,
            tenant_id,
            collection,
            document_id,
            sys_from,
        )?;
        txn.commit().map_err(|e| redb_err("commit", e))?;
        debug!(collection, %document_id, sys_from, removed = prior.is_some(), "document delete");
        Ok(prior)
    }

    /// [`Self::delete`] inside a caller-owned write transaction. Does NOT
    /// commit: the tombstone lands, or rolls back, with every other write
    /// the transaction carries.
    pub fn delete_in_txn(
        &self,
        txn: &WriteTransaction,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        document_id: &StorageKey,
        sys_from: i64,
    ) -> crate::Result<Option<Vec<u8>>> {
        let mut table = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let row = RowRef {
            database_id,
            tenant: tenant_id,
            coll: collection,
            doc_id: document_id,
        };
        let prior = match visible_version(&table, row, None)? {
            Some((_, guard)) => {
                let decoded = decode_value(guard.value())?;
                decoded.is_live().then(|| decoded.body.to_vec())
            }
            None => None,
        };
        if prior.is_some() {
            let key = versioned_doc_key(database_id, tenant_id, collection, document_id, sys_from);
            let val = encode_value(TAG_TOMBSTONE, 0, 0, &[]);
            let mut delta = VersionedDelta::default();
            insert_versioned_counted(&mut table, &key, &val, &mut delta)?;
            apply_versioned_delta(txn, delta)?;
        }
        Ok(prior)
    }
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
