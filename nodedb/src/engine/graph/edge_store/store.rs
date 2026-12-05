// SPDX-License-Identifier: BUSL-1.1

//! EdgeStore root — types, redb table definitions, open/close.
//!
//! Query paths (`get_edge`, `scan_*`, `put_edge_raw`) live in `scan.rs`.
//! Node-level edge reads and journalled cascade replay live in `cascade.rs`. Bitemporal
//! write/read primitives live in `temporal/`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use nodedb_types::{DatabaseId, TenantId};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::home_bytes::ensure_edge_storage_bytes_table;
use super::node_labels::{NODE_LABEL_LSN, NODE_LABEL_VERSIONS};
use super::stats::GRAPH_STATS;
use super::storage_bytes::EDGE_COUNTER;
use super::temporal::visibility::{EDGE_APPLIED, EDGE_CUTS};
use super::temporal::{is_sentinel, parse_versioned_edge_key};
use crate::engine::durability_gate::GatedDatabase;

/// `(collection, src, label, dst, edge_id)` — a base-edge identity (no version suffix).
pub(super) type BaseKey = (String, String, String, String, String);

/// Database- and tenant-qualified `BaseKey`. Used when scanning across tenants.
pub(super) type TenantBaseKey = (u64, u64, String, String, String, String, String);

/// Edge table: composite key `(db, tid, "collection\x00src\x00label\x00dst\x00{system_from:020}")` → value.
///
/// Value is either an `EdgeValuePayload` (zerompk fixarray-5) or a single-byte
/// sentinel (`TOMBSTONE_SENTINEL`, `GDPR_ERASURE_SENTINEL`).
pub(super) const EDGES: TableDefinition<(u64, u64, &str), &[u8]> = TableDefinition::new("edges");

/// Reverse edge index: same versioned key shape as `EDGES` but with
/// `dst`/`src` swapped. Value is empty for live edges, or a sentinel for
/// soft-deleted / erased edges (symmetry with forward).
pub(super) const REVERSE_EDGES: TableDefinition<(u64, u64, &str), &[u8]> =
    TableDefinition::new("reverse_edges");

/// Legacy v1 node identity table key shape: `(db, tid, node_name)` → global
/// surrogate. Superseded by [`NODE_SURROGATES`] (`"node_surrogates_v2"`),
/// which qualifies keys by collection name.
const LEGACY_NODE_SURROGATES_V1: TableDefinition<(u64, u64, &str), u32> =
    TableDefinition::new("node_surrogates");

/// Node identity table: `(db, tid, collection, node_name)` → global surrogate.
///
/// The CSR is rebuilt from `EDGES` on every open, and the edge record names its
/// endpoints but says nothing about their global identity. Without this table
/// the rebuilt index has no surrogate bound to any node until live writes
/// repopulate it, so every cross-engine read — which meets other engines on the
/// surrogate — silently sees an empty graph side after a restart. Keyed per
/// collection so identically named nodes in different collections keep distinct
/// document surrogates. Stored under `"node_surrogates_v2"` so opening a v1
/// store whose `"node_surrogates"` table carries `(u64, u64, &str)` keys does
/// not fail with `TableTypeMismatch`.
pub(super) const NODE_SURROGATES: TableDefinition<(u64, u64, &str, &str), u32> =
    TableDefinition::new("node_surrogates_v2");

pub(super) fn redb_err<E: std::fmt::Display>(ctx: &str, e: E) -> crate::Error {
    crate::Error::Storage {
        engine: "graph".into(),
        detail: format!("{ctx}: {e}"),
    }
}

// Re-export shared Direction from nodedb-types.
pub use nodedb_types::graph::Direction;

/// Decoded edge record yielded by `EdgeStore::scan_all_edges_decoded`:
/// `(database, tenant, collection, src, label, dst, edge_id, properties)`. Current-state
/// only — each base key resolves to its newest version no TRUNCATE hides, and
/// a base whose version is a tombstone or a GDPR erasure is left out.
pub type EdgeRecord = (
    DatabaseId,
    TenantId,
    String,
    String,
    String,
    String,
    String,
    Vec<u8>,
);

/// A single edge with its properties.
#[derive(Debug, Clone)]
pub struct Edge {
    pub collection: String,
    pub src_id: String,
    pub label: String,
    pub dst_id: String,
    /// Optional parallel edge identifier (`""` for default simple edges).
    pub edge_id: String,
    pub properties: Vec<u8>,
}

/// redb-backed edge storage for the Knowledge Graph engine.
///
/// Keys are `(TenantId, versioned_composite_key)` tuples — tenant routing
/// is structural, not lexical. Each Data Plane core owns its own
/// `EdgeStore` instance; no cross-core sharing.
///
/// The database sits behind a durability gate (see
/// [`crate::engine::durability_gate`]).
pub struct EdgeStore {
    pub(super) db: Arc<GatedDatabase>,
    /// The newest WAL LSN a node-label version recorded when the store
    /// opened. Boot replay writes a label version only above it.
    pub(super) label_lsn_floor: u64,
}

impl EdgeStore {
    /// Open or create the edge store database at the given path.
    pub fn open(path: &Path) -> crate::Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }

        let db = GatedDatabase::create(path).map_err(|e| redb_err("open", e))?;

        let (has_legacy, legacy_surrogates) = read_legacy_node_surrogates(&db)?;

        let write_txn = db.begin_write().map_err(|e| redb_err("begin_write", e))?;
        {
            let edges_table = write_txn
                .open_table(EDGES)
                .map_err(|e| redb_err("open edges", e))?;
            let _ = write_txn
                .open_table(REVERSE_EDGES)
                .map_err(|e| redb_err("open reverse_edges", e))?;
            let _ = write_txn
                .open_table(GRAPH_STATS)
                .map_err(|e| redb_err("open graph_stats", e))?;
            let mut surrogates_table = write_txn
                .open_table(NODE_SURROGATES)
                .map_err(|e| redb_err("open node_surrogates_v2", e))?;
            if !legacy_surrogates.is_empty() {
                migrate_legacy_node_surrogates(
                    &edges_table,
                    &mut surrogates_table,
                    &legacy_surrogates,
                )?;
            }
            let _ = write_txn
                .open_table(EDGE_CUTS)
                .map_err(|e| redb_err("open edge_cuts", e))?;
            let _ = write_txn
                .open_table(EDGE_APPLIED)
                .map_err(|e| redb_err("open edge_applied", e))?;
            let _ = write_txn
                .open_table(NODE_LABEL_VERSIONS)
                .map_err(|e| redb_err("open node_label_versions", e))?;
            let _ = write_txn
                .open_table(NODE_LABEL_LSN)
                .map_err(|e| redb_err("open node_label_lsn", e))?;
        }
        // Read transactions open the stored-bytes counter before any write.
        ensure_edge_storage_bytes_table(&write_txn, EDGE_COUNTER)?;
        if has_legacy {
            write_txn
                .delete_table(LEGACY_NODE_SURROGATES_V1)
                .map_err(|e| redb_err("delete legacy node_surrogates", e))?;
        }
        write_txn.commit().map_err(|e| redb_err("commit", e))?;
        let label_lsn_floor = Self::read_label_lsn(&db)?;

        Ok(Self {
            db: Arc::new(db),
            label_lsn_floor,
        })
    }

    /// The underlying redb database.
    pub fn db(&self) -> &Arc<GatedDatabase> {
        &self.db
    }

    /// Persist every commit the durability gate deferred.
    pub fn persist(&self) -> crate::Result<()> {
        self.db
            .persist()
            .map_err(|e| redb_err("persist deferred commits", e))
    }
}

type LegacySurrogateMap = HashMap<(u64, u64), HashMap<String, u32>>;

/// Read all legacy `(db, tid, node) -> surrogate` rows if v1 `"node_surrogates"` exists.
fn read_legacy_node_surrogates(db: &GatedDatabase) -> crate::Result<(bool, LegacySurrogateMap)> {
    let read_txn = db.begin_read().map_err(|e| redb_err("begin_read", e))?;
    let table = match read_txn.open_table(LEGACY_NODE_SURROGATES_V1) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok((false, HashMap::new())),
        Err(redb::TableError::TableTypeMismatch { .. }) => return Ok((true, HashMap::new())),
        Err(e) => return Err(redb_err("open legacy node_surrogates", e)),
    };
    let mut by_scope: LegacySurrogateMap = HashMap::new();
    let iter = table
        .iter()
        .map_err(|e| redb_err("iter legacy node_surrogates", e))?;
    for entry in iter {
        let (key, value) = entry.map_err(|e| redb_err("legacy node surrogate entry", e))?;
        let (db_id, tid, node) = key.value();
        let raw = value.value();
        if raw == 0 {
            continue;
        }
        by_scope
            .entry((db_id, tid))
            .or_default()
            .insert(node.to_string(), raw);
    }
    Ok((true, by_scope))
}

/// Bind each v1 surrogate onto every collection referencing that node in `EDGES`.
fn migrate_legacy_node_surrogates(
    edges_table: &redb::Table<(u64, u64, &str), &[u8]>,
    surrogates_table: &mut redb::Table<(u64, u64, &str, &str), u32>,
    legacy: &LegacySurrogateMap,
) -> crate::Result<()> {
    let iter = edges_table
        .iter()
        .map_err(|e| redb_err("iter edges for surrogate migration", e))?;
    for entry in iter {
        let (key, value) = entry.map_err(|e| redb_err("edge migration entry", e))?;
        if is_sentinel(value.value()) {
            continue;
        }
        let (db_id, tid, composite) = key.value();
        let Some(nodes) = legacy.get(&(db_id, tid)) else {
            continue;
        };
        let Some((collection, src, _, dst, _, _)) = parse_versioned_edge_key(composite) else {
            continue;
        };
        for node in [src, dst] {
            if let Some(&raw) = nodes.get(node)
                && surrogates_table
                    .get((db_id, tid, collection, node))
                    .map_err(|e| redb_err("check node_surrogates_v2", e))?
                    .is_none()
            {
                surrogates_table
                    .insert((db_id, tid, collection, node), raw)
                    .map_err(|e| redb_err("migrate node_surrogates_v2", e))?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_creates_tables_in_new_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph.redb");
        let _ = EdgeStore::open(&path).unwrap();
        assert!(path.exists());
    }

    #[test]
    fn open_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph.redb");
        let _a = EdgeStore::open(&path).unwrap();
        drop(_a);
        let _b = EdgeStore::open(&path).unwrap();
    }

    #[test]
    fn opens_and_migrates_legacy_v1_node_surrogates_table() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("graph.redb");
        {
            let db = redb::Database::create(&path).unwrap();
            let write_txn = db.begin_write().unwrap();
            {
                let mut edges = write_txn.open_table(EDGES).unwrap();
                let key = super::super::temporal::versioned_edge_key(
                    "people", "alice", "knows", "bob", 1,
                )
                .unwrap();
                edges
                    .insert((0u64, 1u64, key.as_str()), [0x95u8, 0].as_slice())
                    .unwrap();

                let mut v1 = write_txn.open_table(LEGACY_NODE_SURROGATES_V1).unwrap();
                v1.insert((0u64, 1u64, "alice"), 10u32).unwrap();
                v1.insert((0u64, 1u64, "bob"), 20u32).unwrap();
                v1.insert((0u64, 1u64, "zero"), 0u32).unwrap();
            }
            write_txn.commit().unwrap();
        }

        let store = EdgeStore::open(&path).expect("v1 store opens without TableTypeMismatch");
        let mut migrated = store.scan_all_node_surrogates().unwrap();
        migrated.sort();
        assert_eq!(
            migrated,
            vec![
                (
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "people".to_string(),
                    "alice".to_string(),
                    10
                ),
                (
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "people".to_string(),
                    "bob".to_string(),
                    20
                ),
            ]
        );
        assert_eq!(
            store
                .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "people", "alice")
                .unwrap(),
            Some(10)
        );
        assert!(matches!(
            store
                .db()
                .begin_read()
                .unwrap()
                .open_table(LEGACY_NODE_SURROGATES_V1),
            Err(redb::TableError::TableDoesNotExist(_))
        ));
        drop(store);

        let reopened = EdgeStore::open(&path).expect("reopening migrated store is idempotent");
        assert_eq!(
            reopened
                .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "people", "bob")
                .unwrap(),
            Some(20)
        );
    }
}
