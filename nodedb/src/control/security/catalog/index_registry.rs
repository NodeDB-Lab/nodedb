// SPDX-License-Identifier: BUSL-1.1

//! Catalog operations on `_system.index_registry`.
//!
//! Key format: `"{database_id}:{tenant_id}:{index_name}"`. Every read that
//! spans more than one index scans the `"{database_id}:{tenant_id}:"` prefix,
//! so an index is always found under the database that owns its collection,
//! never under a fixed database 0.

use super::index_record::{IndexKind, StoredIndexRecord};
use super::index_registry_by_collection::{
    decode_index_record, put_collection_key, remove_collection_key,
};
use super::types::{INDEX_REGISTRY, SystemCatalog, catalog_err};
use redb::{ReadableDatabase, ReadableTable};

/// Key of one index record.
fn index_key(database_id: u64, tenant_id: u64, name: &str) -> String {
    format!("{database_id}:{tenant_id}:{name}")
}

/// Prefix shared by every index record of one (database, tenant).
fn tenant_prefix(database_id: u64, tenant_id: u64) -> String {
    format!("{database_id}:{tenant_id}:")
}

/// Prefix shared by every index record of one database.
fn database_prefix(database_id: u64) -> String {
    format!("{database_id}:")
}

/// Exclusive upper bound for [`database_prefix`].
///
/// The prefix ends with `:`. The next byte after `:` is `;`, so this key sorts
/// immediately past every tenant of the database.
fn database_upper_bound(database_id: u64) -> String {
    format!("{database_id};")
}

impl SystemCatalog {
    /// Upsert one index record and its collection key.
    pub fn put_index_record(&self, record: &StoredIndexRecord) -> crate::Result<()> {
        let key = index_key(record.database_id, record.tenant_id, &record.name);
        let bytes = zerompk::to_msgpack_vec(record)
            .map_err(|e| catalog_err("serialize index record", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(INDEX_REGISTRY)
                .map_err(|e| catalog_err("open index_registry", e))?;
            let prior = table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert index record", e))?
                .map(|prior| decode_index_record(prior.value()))
                .transpose()?;
            put_collection_key(&write_txn, prior.as_ref(), record)?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        self.note_relations_written();
        Ok(())
    }

    /// Read one index record by name, with the calling connection's buffered
    /// transactional DDL merged in — a `CREATE INDEX` this same transaction
    /// has buffered but not yet committed resolves here too.
    pub fn get_index_record(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredIndexRecord>> {
        let committed = self.get_committed_index_record(database_id, tenant_id, name)?;
        Ok(crate::control::catalog_overlay::resolve_index_record(
            database_id,
            tenant_id,
            name,
            committed,
        ))
    }

    /// Committed-only read, bypassing the transaction DDL overlay.
    pub fn get_committed_index_record(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<Option<StoredIndexRecord>> {
        let key = index_key(database_id, tenant_id, name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(INDEX_REGISTRY)
            .map_err(|e| catalog_err("open index_registry", e))?;
        match table.get(key.as_str()) {
            Ok(Some(value)) => Ok(Some(
                zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser index record", e))?,
            )),
            Ok(None) => Ok(None),
            Err(e) => Err(catalog_err("get index record", e)),
        }
    }

    /// The collection an index of `kind` was built on.
    ///
    /// The registry is the only place an index name is bound to a collection,
    /// so a read that names an index and nothing else — `TOPK(<index>, k)` and
    /// its siblings — resolves the collection it must be authorized against
    /// here. `None` when no such index exists, when it belongs to another
    /// kind, or when its collection is soft-dropped: all three leave the read
    /// with no collection to authorize, which is a refusal rather than an
    /// unguarded read.
    pub fn index_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
        kind: IndexKind,
    ) -> crate::Result<Option<String>> {
        Ok(self
            .get_index_record(database_id, tenant_id, name)?
            .filter(|record| record.kind == kind && record.is_visible())
            .map(|record| record.collection))
    }

    /// Remove one index record and its collection key. Returns whether a
    /// record was present.
    pub fn delete_index_record(
        &self,
        database_id: u64,
        tenant_id: u64,
        name: &str,
    ) -> crate::Result<bool> {
        let key = index_key(database_id, tenant_id, name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let removed = {
            let mut table = write_txn
                .open_table(INDEX_REGISTRY)
                .map_err(|e| catalog_err("open index_registry", e))?;
            let prior = table
                .remove(key.as_str())
                .map_err(|e| catalog_err("remove index record", e))?
                .map(|prior| decode_index_record(prior.value()))
                .transpose()?;
            if let Some(prior) = &prior {
                remove_collection_key(&write_txn, prior)?;
            }
            prior.is_some()
        };
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        if removed {
            self.note_relations_written();
        }
        Ok(removed)
    }

    /// Every index record of one (database, tenant), in key order, with the
    /// calling connection's buffered transactional DDL merged in.
    pub fn list_index_records(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        let committed = self.list_committed_index_records(database_id, tenant_id)?;
        Ok(crate::control::catalog_overlay::resolve_index_records(
            database_id,
            tenant_id,
            committed,
        ))
    }

    /// Committed-only listing, bypassing the transaction DDL overlay.
    pub fn list_committed_index_records(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        list_committed_index_records_in(&read_txn, database_id, tenant_id)
    }

    /// Every index record of one database, across every tenant, in key order.
    ///
    /// The scan is bounded to the database's key range.
    pub fn list_index_records_in_database(
        &self,
        database_id: u64,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        let prefix = database_prefix(database_id);
        let upper = database_upper_bound(database_id);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(INDEX_REGISTRY)
            .map_err(|e| catalog_err("open index_registry", e))?;
        let mut out = Vec::new();
        for item in table
            .range(prefix.as_str()..upper.as_str())
            .map_err(|e| catalog_err("range index_registry", e))?
        {
            let (_, value) = item.map_err(|e| catalog_err("read index record", e))?;
            out.push(
                zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser index record", e))?,
            );
        }
        Ok(out)
    }

    /// Every index record attached to one collection, with the calling
    /// connection's buffered transactional DDL merged in. The committed read
    /// scans the collection's keys only.
    pub fn list_index_records_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<Vec<StoredIndexRecord>> {
        let committed =
            self.list_committed_index_records_for_collection(database_id, tenant_id, collection)?;
        Ok(crate::control::catalog_overlay::resolve_index_records(
            database_id,
            tenant_id,
            committed,
        )
        .into_iter()
        .filter(|r| r.collection == collection)
        .collect())
    }

    /// Every index record in the catalog, across databases and tenants. Used
    /// by the boot-time registry seeding and by the integrity verifier.
    pub fn list_all_index_records(&self) -> crate::Result<Vec<StoredIndexRecord>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(INDEX_REGISTRY)
            .map_err(|e| catalog_err("open index_registry", e))?;
        let mut out = Vec::new();
        for item in table
            .range(..)
            .map_err(|e| catalog_err("range index_registry", e))?
        {
            let (_, value) = item.map_err(|e| catalog_err("read index record", e))?;
            out.push(
                zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser index record", e))?,
            );
        }
        Ok(out)
    }

    /// Flip `is_active` on every index record of one collection atomically,
    /// mirroring the collection's own soft-delete state. Returns the number of
    /// records changed.
    pub fn set_index_records_active_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        is_active: bool,
    ) -> crate::Result<usize> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let changed = {
            let keys = write_txn
                .open_table(super::tables::INDEX_REGISTRY_BY_COLLECTION)
                .map_err(|e| catalog_err("open index_registry_by_collection", e))?;
            let mut records = write_txn
                .open_table(INDEX_REGISTRY)
                .map_err(|e| catalog_err("open index_registry", e))?;
            let mut updates = Vec::new();
            for item in keys
                .range((database_id, tenant_id, collection, "")..)
                .map_err(|e| catalog_err("range index_registry_by_collection", e))?
            {
                let (key, _) = item.map_err(|e| catalog_err("read index collection key", e))?;
                let (db, tenant, owner, name) = key.value();
                if db != database_id || tenant != tenant_id || owner != collection {
                    break;
                }
                let record_key = index_key(database_id, tenant_id, name);
                let Some(value) = records
                    .get(record_key.as_str())
                    .map_err(|e| catalog_err("get index record", e))?
                else {
                    continue;
                };
                let mut record = decode_index_record(value.value())?;
                if record.is_active == is_active {
                    continue;
                }
                record.is_active = is_active;
                let bytes = zerompk::to_msgpack_vec(&record)
                    .map_err(|e| catalog_err("serialize index record", e))?;
                updates.push((record_key, bytes));
            }
            for (record_key, bytes) in &updates {
                records
                    .insert(record_key.as_str(), bytes.as_slice())
                    .map_err(|e| catalog_err("insert index record", e))?;
            }
            updates.len()
        };
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        if changed > 0 {
            self.note_relations_written();
        }
        Ok(changed)
    }

    /// Remove every index record of one collection atomically. Returns the
    /// number removed.
    pub fn delete_index_records_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<usize> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let removed = {
            let mut to_remove = Vec::new();
            {
                let keys = write_txn
                    .open_table(super::tables::INDEX_REGISTRY_BY_COLLECTION)
                    .map_err(|e| catalog_err("open index_registry_by_collection", e))?;
                for item in keys
                    .range((database_id, tenant_id, collection, "")..)
                    .map_err(|e| catalog_err("range index_registry_by_collection", e))?
                {
                    let (key, _) = item.map_err(|e| catalog_err("read index collection key", e))?;
                    let (db, tenant, owner, name) = key.value();
                    if db != database_id || tenant != tenant_id || owner != collection {
                        break;
                    }
                    to_remove.push(name.to_owned());
                }
            }
            let mut records = write_txn
                .open_table(INDEX_REGISTRY)
                .map_err(|e| catalog_err("open index_registry", e))?;
            let mut count = 0usize;
            for name in &to_remove {
                let record_key = index_key(database_id, tenant_id, name);
                let prior = records
                    .remove(record_key.as_str())
                    .map_err(|e| catalog_err("remove index record", e))?
                    .map(|prior| decode_index_record(prior.value()))
                    .transpose()?;
                if let Some(prior) = &prior {
                    remove_collection_key(&write_txn, prior)?;
                    count += 1;
                }
            }
            count
        };
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        if removed > 0 {
            self.note_relations_written();
        }
        Ok(removed)
    }
}

/// Every committed index record of one (database, tenant), read inside
/// `read_txn`. Shared by [`SystemCatalog`] and the read-only boot handle.
pub(super) fn list_committed_index_records_in(
    read_txn: &redb::ReadTransaction,
    database_id: u64,
    tenant_id: u64,
) -> crate::Result<Vec<StoredIndexRecord>> {
    let prefix = tenant_prefix(database_id, tenant_id);
    let table = read_txn
        .open_table(INDEX_REGISTRY)
        .map_err(|e| catalog_err("open index_registry", e))?;
    let mut out = Vec::new();
    for item in table
        .range(prefix.as_str()..)
        .map_err(|e| catalog_err("range index_registry", e))?
    {
        let (key, value) = item.map_err(|e| catalog_err("read index record", e))?;
        if !key.value().starts_with(prefix.as_str()) {
            break;
        }
        out.push(
            zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser index record", e))?,
        );
    }
    Ok(out)
}

#[cfg(test)]
#[path = "index_registry_tests.rs"]
mod tests;
