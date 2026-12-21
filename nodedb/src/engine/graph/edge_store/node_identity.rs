// SPDX-License-Identifier: BUSL-1.1

//! Durable node → `Surrogate` bindings.
//!
//! The CSR index is rebuilt from the edge table on every open. An edge record
//! names its endpoints but carries no global identity, so a rebuilt index knows
//! the graph's shape and nothing about how it meets the other engines — which
//! all key on the surrogate. This table is where that binding survives.
//!
//! Writes go through the edge-write transaction (see
//! `temporal::write::put_edge_versioned_with_stats`) so an edge and its
//! endpoints' identities commit together. This module owns the read and the
//! removal.

use nodedb_types::{DatabaseId, TenantId};
use redb::{ReadableDatabase, ReadableTable};

use super::store::{EdgeStore, NODE_SURROGATES, redb_err};

/// One durable identity binding: `(database, tenant, collection, node name, surrogate)`.
pub type NodeSurrogateRecord = (DatabaseId, TenantId, String, String, u32);

impl EdgeStore {
    /// Every node identity binding in this store, for CSR rebuild.
    ///
    /// One pass over a table with one row per `(collection, node)` — the rebuild
    /// already walks every edge, and this adds a walk over a strictly smaller
    /// table rather than a per-node point lookup.
    pub fn scan_all_node_surrogates(&self) -> crate::Result<Vec<NodeSurrogateRecord>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = match read_txn.open_table(NODE_SURROGATES) {
            Ok(t) => t,
            // A store written before this table existed has no bindings to
            // restore. That is the pre-existing state, not an error.
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(redb_err("open node_surrogates", e)),
        };

        let mut out = Vec::new();
        let iter = table
            .iter()
            .map_err(|e| redb_err("iter node_surrogates", e))?;
        for entry in iter {
            let (key, value) = entry.map_err(|e| redb_err("node surrogate entry", e))?;
            let (db, tid, collection, node) = key.value();
            let raw = value.value();
            if raw == 0 {
                continue;
            }
            out.push((
                DatabaseId::new(db),
                TenantId::new(tid),
                collection.to_string(),
                node.to_string(),
                raw,
            ));
        }
        Ok(out)
    }

    /// The surrogate `(collection, node)` is durably bound to, `None` when it
    /// has no binding.
    pub fn node_surrogate(
        &self,
        db: DatabaseId,
        tid: TenantId,
        collection: &str,
        node: &str,
    ) -> crate::Result<Option<u32>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| redb_err("begin_read", e))?;
        let table = match read_txn.open_table(NODE_SURROGATES) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(redb_err("open node_surrogates", e)),
        };
        Ok(table
            .get((db.as_u64(), tid.as_u64(), collection, node))
            .map_err(|e| redb_err("read node surrogate", e))?
            .map(|value| value.value())
            .filter(|raw| *raw != 0))
    }

    /// Drop `(collection, node)`'s identity binding.
    ///
    /// Called when the node itself goes away. Leaving the row behind would
    /// resurrect the binding on the next rebuild and hand a live surrogate to a
    /// node that no longer exists.
    pub fn delete_node_surrogate(
        &self,
        db: DatabaseId,
        tid: TenantId,
        collection: &str,
        node: &str,
    ) -> crate::Result<()> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        {
            let mut table = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates", e))?;
            table
                .remove((db.as_u64(), tid.as_u64(), collection, node))
                .map_err(|e| redb_err("remove node surrogate", e))?;
        }
        write_txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }

    /// Bind `(collection, node)` to the surrogate `raw`, replacing any binding
    /// it had.
    ///
    /// A rolled-back node delete uses it to put back the binding the delete
    /// dropped.
    pub fn bind_node_surrogate(
        &self,
        db: DatabaseId,
        tid: TenantId,
        collection: &str,
        node: &str,
        raw: u32,
    ) -> crate::Result<()> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("begin_write", e))?;
        {
            let mut table = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates", e))?;
            table
                .insert((db.as_u64(), tid.as_u64(), collection, node), raw)
                .map_err(|e| redb_err("insert node surrogate", e))?;
        }
        write_txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "node_identity_tests.rs"]
mod tests;
