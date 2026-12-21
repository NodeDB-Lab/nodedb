// SPDX-License-Identifier: BUSL-1.1

//! Checkpoint metadata operations for the system catalog.

use super::checkpoint::key_of;
use super::types::{CHECKPOINTS, CheckpointRecord, SystemCatalog, catalog_err};
use redb::{ReadableDatabase, ReadableTable};

/// Identifies the document a checkpoint call operates on.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointDoc<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub doc_id: &'a str,
}

impl<'a> CheckpointDoc<'a> {
    pub fn new(database_id: u64, tenant_id: u64, collection: &'a str, doc_id: &'a str) -> Self {
        Self {
            database_id,
            tenant_id,
            collection,
            doc_id,
        }
    }

    fn prefix(&self) -> String {
        CheckpointRecord::doc_prefix(
            self.database_id,
            self.tenant_id,
            self.collection,
            self.doc_id,
        )
    }

    fn upper_bound(&self) -> String {
        CheckpointRecord::doc_upper_bound(
            self.database_id,
            self.tenant_id,
            self.collection,
            self.doc_id,
        )
    }

    fn key(&self, checkpoint_name: &str) -> String {
        key_of(
            self.database_id,
            self.tenant_id,
            self.collection,
            self.doc_id,
            checkpoint_name,
        )
    }
}

impl SystemCatalog {
    /// Store a checkpoint record.
    pub fn put_checkpoint(&self, record: &CheckpointRecord) -> crate::Result<()> {
        let key = record.catalog_key();
        let bytes =
            zerompk::to_msgpack_vec(record).map_err(|e| catalog_err("serialize checkpoint", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert checkpoint", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Delete a checkpoint. Returns true if it existed.
    pub fn delete_checkpoint(
        &self,
        doc: CheckpointDoc<'_>,
        checkpoint_name: &str,
    ) -> crate::Result<bool> {
        let key = doc.key(checkpoint_name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            existed = table
                .remove(key.as_str())
                .map_err(|e| catalog_err("delete checkpoint", e))?
                .is_some();
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(existed)
    }

    /// Get a single checkpoint by name.
    pub fn get_checkpoint(
        &self,
        doc: CheckpointDoc<'_>,
        checkpoint_name: &str,
    ) -> crate::Result<Option<CheckpointRecord>> {
        let key = doc.key(checkpoint_name);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CHECKPOINTS)
            .map_err(|e| catalog_err("open checkpoints", e))?;
        match table
            .get(key.as_str())
            .map_err(|e| catalog_err("get checkpoint", e))?
        {
            Some(guard) => {
                let record: CheckpointRecord = zerompk::from_msgpack(guard.value())
                    .map_err(|e| catalog_err("deserialize checkpoint", e))?;
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    /// Every checkpoint of every document, in key order.
    pub fn load_all_checkpoints(&self) -> crate::Result<Vec<CheckpointRecord>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CHECKPOINTS)
            .map_err(|e| catalog_err("open checkpoints", e))?;
        let mut records = Vec::new();
        for entry in table
            .iter()
            .map_err(|e| catalog_err("scan checkpoints", e))?
        {
            let (_key, value) = entry.map_err(|e| catalog_err("iterate checkpoints", e))?;
            records.push(
                zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deserialize checkpoint", e))?,
            );
        }
        Ok(records)
    }

    /// List all checkpoints for a document, ordered by created_at descending.
    ///
    /// The scan is bounded to the document's key range, so a catalog holding
    /// many databases reads only the rows it returns.
    pub fn list_checkpoints(
        &self,
        doc: CheckpointDoc<'_>,
        limit: usize,
    ) -> crate::Result<Vec<CheckpointRecord>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CHECKPOINTS)
            .map_err(|e| catalog_err("open checkpoints", e))?;

        let prefix = doc.prefix();
        let upper = doc.upper_bound();
        let mut records = Vec::new();
        let range = table
            .range(prefix.as_str()..upper.as_str())
            .map_err(|e| catalog_err("range scan checkpoints", e))?;
        for entry in range {
            let (_key, value) = entry.map_err(|e| catalog_err("iterate checkpoints", e))?;
            let record: CheckpointRecord = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deserialize checkpoint", e))?;
            records.push(record);
        }

        // Sort by created_at descending (most recent first).
        records.sort_by_key(|r| std::cmp::Reverse(r.created_at));

        if records.len() > limit && limit > 0 {
            records.truncate(limit);
        }
        Ok(records)
    }

    /// Keys of every checkpoint for a document created before `before_timestamp`.
    ///
    /// The boundary is exclusive: `created_at == before_timestamp` is kept.
    fn checkpoint_keys_before(
        &self,
        doc: CheckpointDoc<'_>,
        before_timestamp: u64,
    ) -> crate::Result<Vec<String>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(CHECKPOINTS)
            .map_err(|e| catalog_err("open checkpoints", e))?;

        let prefix = doc.prefix();
        let upper = doc.upper_bound();
        let range = table
            .range(prefix.as_str()..upper.as_str())
            .map_err(|e| catalog_err("range scan checkpoints", e))?;

        let mut keys = Vec::new();
        for entry in range {
            let (key, value) = entry.map_err(|e| catalog_err("iterate checkpoints", e))?;
            let record: CheckpointRecord = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deserialize checkpoint", e))?;
            if record.created_at < before_timestamp {
                keys.push(key.value().to_owned());
            }
        }
        Ok(keys)
    }

    /// Count the checkpoints a `delete_checkpoints_before` call removes.
    ///
    /// The leader reports this to the client before proposing the range delete.
    pub fn count_checkpoints_before(
        &self,
        doc: CheckpointDoc<'_>,
        before_timestamp: u64,
    ) -> crate::Result<usize> {
        self.checkpoint_keys_before(doc, before_timestamp)
            .map(|keys| keys.len())
    }

    /// Delete all checkpoints for a document created before a given timestamp.
    ///
    /// Used by COMPACT HISTORY to clean up checkpoints that reference
    /// oplog entries that have been discarded. The boundary is exclusive.
    pub fn delete_checkpoints_before(
        &self,
        doc: CheckpointDoc<'_>,
        before_timestamp: u64,
    ) -> crate::Result<usize> {
        let keys_to_delete = self.checkpoint_keys_before(doc, before_timestamp)?;
        if keys_to_delete.is_empty() {
            return Ok(0);
        }

        let count = keys_to_delete.len();
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            for key in &keys_to_delete {
                table
                    .remove(key.as_str())
                    .map_err(|e| catalog_err("delete checkpoint", e))?;
            }
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(count)
    }

    /// Copy every checkpoint of one collection from `source` into `target`.
    ///
    /// Returns the number of rows written. `CLONE DATABASE` calls this so a
    /// clone answers `SHOW VERSIONS` and `AT VERSION` the way its source does.
    pub fn copy_checkpoints_for_collection(
        &self,
        source: u64,
        target: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<usize> {
        let lower = format!("{source}:{tenant_id}:{collection}:");
        let upper = format!("{source}:{tenant_id}:{collection};");
        let mut copied = Vec::new();
        {
            let read_txn = self
                .db
                .begin_read()
                .map_err(|e| catalog_err("read txn", e))?;
            let table = read_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            for entry in table
                .range(lower.as_str()..upper.as_str())
                .map_err(|e| catalog_err("range scan checkpoints", e))?
            {
                let (_key, value) = entry.map_err(|e| catalog_err("iterate checkpoints", e))?;
                let mut record: CheckpointRecord = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deserialize checkpoint", e))?;
                record.database_id = target;
                copied.push(record);
            }
        }
        if copied.is_empty() {
            return Ok(0);
        }

        // One transaction: a clone reads either every checkpoint of the
        // collection or none of them.
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            for record in &copied {
                let bytes = zerompk::to_msgpack_vec(record)
                    .map_err(|e| catalog_err("serialize checkpoint", e))?;
                table
                    .insert(record.catalog_key().as_str(), bytes.as_slice())
                    .map_err(|e| catalog_err("insert checkpoint", e))?;
            }
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(copied.len())
    }

    /// Remove every checkpoint of one collection, across its documents.
    /// Returns how many rows went.
    pub fn delete_checkpoints_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<usize> {
        let lower = format!("{database_id}:{tenant_id}:{collection}:");
        let upper = format!("{database_id}:{tenant_id}:{collection};");
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let removed = {
            let mut table = write_txn
                .open_table(CHECKPOINTS)
                .map_err(|e| catalog_err("open checkpoints", e))?;
            // A collection name can hold ':', so the range only yields
            // candidates: the stored collection must match exactly.
            let mut keys = Vec::new();
            for entry in table
                .range(lower.as_str()..upper.as_str())
                .map_err(|e| catalog_err("range scan checkpoints", e))?
            {
                let (key, value) = entry.map_err(|e| catalog_err("iterate checkpoints", e))?;
                let record: CheckpointRecord = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deserialize checkpoint", e))?;
                if record.collection == collection {
                    keys.push(key.value().to_string());
                }
            }
            for key in &keys {
                table
                    .remove(key.as_str())
                    .map_err(|e| catalog_err("remove checkpoint", e))?;
            }
            keys.len()
        };
        write_txn.commit().map_err(|e| catalog_err("commit", e))?;
        Ok(removed)
    }
}

#[cfg(test)]
#[path = "checkpoints_tests.rs"]
mod tests;
