// SPDX-License-Identifier: BUSL-1.1

//! Durable dead-letter entries for rejected CRDT deltas.
//!
//! A rejected delta changes no CRDT state, and its record carries an abort
//! marker, so restart replay never reaches it. The entry it left is state of
//! its own. It is stored here when the rejection happens and read back when
//! the tenant's CRDT engine is created.
//!
//! Storage: the `crdt_dead_letters` redb table, keyed
//! `"{database_id}:{tenant_id}:{source_lsn:020}"`. The key names the record
//! that produced the entry, so storing an entry for a record twice keeps one.
//! The value is the entry as MessagePack.

use nodedb_crdt::DeadLetter;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::engine::SparseEngine;
use super::tables::redb_err;

/// Table definition for stored dead-letter entries.
pub(super) const CRDT_DEAD_LETTERS: TableDefinition<&str, &[u8]> =
    TableDefinition::new("crdt_dead_letters");

fn dead_letter_prefix(database_id: u64, tenant_id: u64) -> String {
    format!("{database_id}:{tenant_id}:")
}

fn entry_key(database_id: u64, tenant_id: u64, source_lsn: u64) -> String {
    format!("{database_id}:{tenant_id}:{source_lsn:020}")
}

/// The tenant a key belongs to.
fn key_tenant(key: &str) -> crate::Result<u64> {
    key.split(':')
        .nth(1)
        .and_then(|tenant| tenant.parse::<u64>().ok())
        .ok_or_else(|| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("malformed crdt dead-letter key: {key}"),
        })
}

fn decode(key: &str, bytes: &[u8]) -> crate::Result<DeadLetter> {
    zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Storage {
        engine: "sparse".into(),
        detail: format!("decode crdt dead-letter {key}: {e}"),
    })
}

impl SparseEngine {
    /// Store `entry`, produced by the record at `source_lsn`.
    pub fn put_crdt_dead_letter(
        &self,
        database_id: u64,
        tenant_id: u64,
        source_lsn: u64,
        entry: &DeadLetter,
    ) -> crate::Result<()> {
        let bytes = zerompk::to_msgpack_vec(entry).map_err(|e| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("encode crdt dead-letter: {e}"),
        })?;
        let key = entry_key(database_id, tenant_id, source_lsn);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let mut table = txn
                .open_table(CRDT_DEAD_LETTERS)
                .map_err(|e| redb_err("open crdt dead letters", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| redb_err("insert crdt dead letter", e))?;
        }
        txn.commit()
            .map_err(|e| redb_err("commit crdt dead letter", e))
    }

    /// Every stored entry of one tenant in one database, in record order.
    pub fn load_crdt_dead_letters(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> crate::Result<Vec<DeadLetter>> {
        let prefix = dead_letter_prefix(database_id, tenant_id);
        let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = read_txn
            .open_table(CRDT_DEAD_LETTERS)
            .map_err(|e| redb_err("open crdt dead letters", e))?;
        let mut out = Vec::new();
        for entry in table
            .range(prefix.as_str()..)
            .map_err(|e| redb_err("range crdt dead letters", e))?
        {
            let (k, v) = entry.map_err(|e| redb_err("scan crdt dead letter", e))?;
            let key = k.value();
            if !key.starts_with(prefix.as_str()) {
                break;
            }
            out.push(decode(key, v.value())?);
        }
        Ok(out)
    }

    /// Remove every stored entry of one collection. Returns how many.
    pub fn delete_crdt_dead_letters_for_collection(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<usize> {
        let prefix = dead_letter_prefix(database_id, tenant_id);
        self.delete_crdt_dead_letters_where(|key, entry| {
            Ok(key.starts_with(prefix.as_str()) && entry.collection == collection)
        })
    }

    /// Remove every stored entry of `tenant_id`, in every database. Returns
    /// how many.
    pub fn delete_crdt_dead_letters_for_tenant(&self, tenant_id: u64) -> crate::Result<usize> {
        self.delete_crdt_dead_letters_where(|key, _| Ok(key_tenant(key)? == tenant_id))
    }

    fn delete_crdt_dead_letters_where(
        &self,
        doomed: impl Fn(&str, &DeadLetter) -> crate::Result<bool>,
    ) -> crate::Result<usize> {
        let keys: Vec<String> = {
            let read_txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
            let table = read_txn
                .open_table(CRDT_DEAD_LETTERS)
                .map_err(|e| redb_err("open crdt dead letters", e))?;
            let mut out = Vec::new();
            for entry in table
                .iter()
                .map_err(|e| redb_err("iter crdt dead letters", e))?
            {
                let (k, v) = entry.map_err(|e| redb_err("scan crdt dead letter", e))?;
                let key = k.value();
                if doomed(key, &decode(key, v.value())?)? {
                    out.push(key.to_string());
                }
            }
            out
        };
        if keys.is_empty() {
            return Ok(0);
        }
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let mut table = txn
                .open_table(CRDT_DEAD_LETTERS)
                .map_err(|e| redb_err("open crdt dead letters", e))?;
            for key in &keys {
                table
                    .remove(key.as_str())
                    .map_err(|e| redb_err("remove crdt dead letter", e))?;
            }
        }
        txn.commit()
            .map_err(|e| redb_err("commit crdt dead letter purge", e))?;
        Ok(keys.len())
    }

    /// Replace the dead-letter table with a same-named table of another
    /// value type, so every later read or write of it fails.
    #[cfg(test)]
    pub(crate) fn break_crdt_dead_letter_table_for_test(&self) {
        let txn = self.db.begin_write().expect("write txn");
        txn.delete_table(CRDT_DEAD_LETTERS).expect("delete table");
        {
            let wrong: TableDefinition<&str, u64> = TableDefinition::new("crdt_dead_letters");
            txn.open_table(wrong).expect("create mismatched table");
        }
        txn.commit().expect("commit");
    }

    /// Store `bytes` as the entry of the record at `source_lsn`, unchecked.
    #[cfg(test)]
    pub(crate) fn put_raw_crdt_dead_letter_for_test(
        &self,
        database_id: u64,
        tenant_id: u64,
        source_lsn: u64,
        bytes: &[u8],
    ) {
        let key = entry_key(database_id, tenant_id, source_lsn);
        let txn = self.db.begin_write().expect("write txn");
        {
            let mut table = txn.open_table(CRDT_DEAD_LETTERS).expect("open table");
            table.insert(key.as_str(), bytes).expect("insert");
        }
        txn.commit().expect("commit");
    }
}

#[cfg(test)]
#[path = "crdt_dead_letter_tests.rs"]
mod tests;
