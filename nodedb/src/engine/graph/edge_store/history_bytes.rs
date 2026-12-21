// SPDX-License-Identifier: BUSL-1.1

//! The bytes an edge collection's stored versions hold.

use nodedb_types::TenantId;
use redb::{ReadableDatabase, ReadableTable};

use super::store::{EDGES, EdgeStore, redb_err};

impl EdgeStore {
    /// Bytes every stored version of `collection`'s edges holds, live and
    /// ended: each forward key and its value. The reverse index mirrors the
    /// keys, so it counts once more.
    pub fn collection_version_bytes(
        &self,
        db: u64,
        tid: TenantId,
        collection: &str,
    ) -> crate::Result<u64> {
        let t = tid.as_u64();
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read edge bytes", e))?;
        let edges = read_txn
            .open_table(EDGES)
            .map_err(|e| redb_err("open edges bytes", e))?;
        let prefix = format!("{collection}\x00");
        let mut bytes = 0u64;
        for entry in edges
            .range((db, t, prefix.as_str())..)
            .map_err(|e| redb_err("range edge bytes", e))?
        {
            let (key, value) = entry.map_err(|e| redb_err("entry edge bytes", e))?;
            let (kd, kt, composite) = key.value();
            if kd != db || kt != t || !composite.starts_with(&prefix) {
                break;
            }
            let row = 2 * (composite.len() + 16) + value.value().len();
            bytes = bytes.saturating_add(row as u64);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "history_bytes_tests.rs"]
mod tests;
