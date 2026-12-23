// SPDX-License-Identifier: BUSL-1.1

//! Pure collection-name extractors for `TenantDataSnapshot` section keys.
//!
//! `TenantDataSnapshot` sections key their entries with three distinct scoped
//! formats (see [`crate::types::TenantDataSnapshot`] field docs):
//!
//! - **db-tenant-scoped** — `"{db}:{tid}:{collection}[:suffix...]"` (documents,
//!   indexes, timeseries memtable, vectors). Documents and indexes carry a
//!   trailing per-row suffix after the collection; vectors and timeseries have
//!   no suffix. The collection never contains `':'` or `'\0'`. Use
//!   [`extract_db_tenant_scoped_collection`].
//! - **db-scoped (collection-last)** — `"{db}:{tid}:{collection}"` where the
//!   collection is the remainder and can itself contain `':'` (flushed-ts
//!   segments, columnar engines, kv tables). Use [`extract_db_scoped_collection`].
//!
//! Every extracted collection is the name the Data Plane stores it under:
//! database-qualified (`"{db}/{name}"`) outside the default database.
//! [`homes_of_stored`] maps a stored record to its homes by the shared
//! [`RecordHomes`] rule: a row by its collection, an edge by its endpoints.
//!
//! The Raft snapshot SEND builder filters sections by the homes of each
//! entry, so the parsing lives here once.
//!
//! The backup orchestrator and MOVE TENANT capture filter a fully-gathered,
//! single-tenant [`TenantDataSnapshot`] *in place* to the vShards one node is
//! the assigned source for, preserving the section shapes the RESTORE merge
//! path consumes. [`retain_tenant_data_for_vshards`] keeps each record on the
//! source of its owner home, so every record is captured exactly once.

use std::cell::RefCell;
use std::collections::HashSet;

use nodedb_types::{CollectionKey, CollectionKeyError, DatabaseId, QualifiedCollection};

use crate::engine::graph::edge_store::parse_versioned_edge_key;
use crate::types::{HomedRecord, RecordHomes, TenantDataSnapshot};

/// One snapshot entry, named as the Data Plane stores it.
#[derive(Debug, Clone, Copy)]
pub enum StoredRecord<'a> {
    /// A row, or a per-collection section, of `collection`.
    Row { collection: &'a str },
    /// A graph edge of `collection` from `src` to `dst`.
    Edge {
        collection: &'a str,
        src: &'a str,
        dst: &'a str,
    },
    /// Cells of the array `array` that route to `vshard`.
    ArrayCells { array: &'a str, vshard: u32 },
}

impl<'a> StoredRecord<'a> {
    /// The collection the entry belongs to, as the Data Plane stores it.
    pub fn collection(self) -> &'a str {
        match self {
            Self::Row { collection } | Self::Edge { collection, .. } => collection,
            Self::ArrayCells { array, .. } => array,
        }
    }

    /// The edge a versioned edge key names, or `None` for a malformed key.
    pub fn from_edge_key(key: &'a str) -> Option<Self> {
        parse_versioned_edge_key(key).map(|(collection, src, _, dst, _, _)| Self::Edge {
            collection,
            src,
            dst,
        })
    }
}

/// The catalog key of a collection named as the Data Plane stores it in
/// `database_id`. A name not in the stored form of `database_id` is an error.
pub fn stored_collection_key(
    database_id: DatabaseId,
    stored: &str,
) -> Result<CollectionKey<'_>, CollectionKeyError> {
    CollectionKey::from_qualified_str(database_id, stored)
}

/// The homes of a record stored in `database_id`.
///
/// Deterministic, so every node that filters the same entry assigns it the
/// same homes. A row whose collection is not in the stored form of
/// `database_id` is an error.
pub fn homes_of_stored(
    database_id: DatabaseId,
    record: StoredRecord<'_>,
) -> Result<RecordHomes, CollectionKeyError> {
    Ok(match record {
        StoredRecord::Row { collection } => RecordHomes::of(HomedRecord::Row(
            stored_collection_key(database_id, collection)?,
        )),
        StoredRecord::Edge { src, dst, .. } => RecordHomes::of(HomedRecord::Edge { src, dst }),
        StoredRecord::ArrayCells { vshard, .. } => RecordHomes::of(HomedRecord::ArrayCells {
            vshard: crate::types::VShardId::new(vshard),
        }),
    })
}

/// The vShard of a collection named as the Data Plane stores it in
/// `database_id`: the home of its rows.
pub fn vshard_of_stored(database_id: DatabaseId, stored: &str) -> Result<u32, CollectionKeyError> {
    Ok(
        homes_of_stored(database_id, StoredRecord::Row { collection: stored })?
            .owner()
            .as_u32(),
    )
}

/// Extract the collection from a `"{db}:{tid}:{collection}[:suffix...]"` key.
///
/// Used by documents, indexes, vectors, and timeseries-memtable sections,
/// whose keys carry the leading `{db}:{tid}:` component and (for documents /
/// indexes) a trailing per-row suffix after the collection. Verifies the
/// embedded tenant matches `tenant_id`; the collection is the first
/// ':'-or-'\0'-delimited token after the prefix. Returns `None` on prefix
/// mismatch, too-few parts, or empty collection.
pub fn extract_db_tenant_scoped_collection(key: &str, tenant_id: u64) -> Option<&str> {
    let mut it = key.splitn(3, ':');
    let _db = it.next()?;
    let tid = it.next()?;
    if tid.parse::<u64>().ok()? != tenant_id {
        return None;
    }
    let rest = it.next()?;
    let coll = rest.split([':', '\u{0}']).next()?;
    if coll.is_empty() { None } else { Some(coll) }
}

/// Extract the collection from a db-scoped `"{db}:{tid}:{collection}"` key,
/// verifying the embedded tenant matches `tenant_id`.
///
/// The first two ':' are structural (db, tid); the collection can itself
/// contain ':'. Returns `None` when the key has fewer than three parts or the
/// tenant does not match.
pub fn extract_db_scoped_collection(key: &str, tenant_id: u64) -> Option<&str> {
    let mut it = key.splitn(3, ':');
    let _db = it.next()?;
    let tid = it.next()?;
    let coll = it.next()?;
    if tid.parse::<u64>().ok()? != tenant_id || coll.is_empty() {
        return None;
    }
    Some(coll)
}

/// Filter a single-tenant [`TenantDataSnapshot`] in place to the records whose
/// owner home is in `source_vshards`.
///
/// The backup orchestrator gathers a full per-node snapshot (under RF>1 every
/// replica holds the full vshard data), then calls this so each node
/// contributes EXACTLY the vshards it is the assigned source for — the union
/// over nodes covers each record once (no duplication, no loss). A graph edge
/// is kept by the source of its `from_key(src)` home, never by the source of
/// its collection: that node holds the edge whatever the node count and RF.
/// The retained section shapes are unchanged, so the RESTORE merge path
/// (`merge_sections`) consumes the output exactly as before.
///
/// `homes_of` maps a record to its homes, to `None` to drop it, or to an error
/// for a collection name not in the stored form of the snapshot's database
/// (the caller passes [`homes_of_stored`] for that database). The first such
/// error fails the call and leaves `snap` unspecified. Every section kind
/// the snapshot carries is classified here so adding a section without
/// updating this filter is impossible to miss:
///
/// - db-tenant-scoped keys (`documents`, `indexes`, `documents_versioned`,
///   `indexes_versioned`, `vectors`, `timeseries`) via
///   [`extract_db_tenant_scoped_collection`].
/// - db-scoped keys (`flushed_ts_segments`, `columnar_engines`, `kv_tables`)
///   via [`extract_db_scoped_collection`].
/// - graph `edges` via [`StoredRecord::from_edge_key`], homed on endpoints.
///   The hidden edge versions, cuts and applied ordinals are dropped.
/// - `surrogate_pk` by its explicit `collection` field (the bare name),
///   qualified with the entry's database.
/// - CRDT (`crdt_state`): per-collection, tenant-explicit. Each entry carries
///   its single collection, so it is kept iff that collection's vshard is in
///   `source_vshards` — the node owning the collection keeps it, every other
///   node drops it (captured exactly once, never duplicated).
/// - `arrays` by the vShard each blob's cells route to.
/// - `synced_text` by its explicit `collection` field (the stored name).
/// - `vector_versions` like `vectors`: the restore installs every vector
///   node at its span.
/// - the index image sections (`sparse_vectors`, `spatial_indexes`) are
///   dropped: the restore rebuilds those indexes.
/// - `spatial_srids` like `spatial_indexes`' keys: the restore installs each
///   index's SRID.
pub fn retain_tenant_data_for_vshards(
    snap: &mut TenantDataSnapshot,
    tenant_id: u64,
    source_vshards: &HashSet<u32>,
    homes_of: impl Fn(StoredRecord<'_>) -> Result<Option<RecordHomes>, CollectionKeyError>,
) -> Result<(), CollectionKeyError> {
    let failure: RefCell<Option<CollectionKeyError>> = RefCell::new(None);
    let owned = |record: StoredRecord<'_>| match homes_of(record) {
        Ok(homes) => homes.is_some_and(|homes| homes.owned_by(source_vshards)),
        Err(e) => {
            failure.borrow_mut().get_or_insert(e);
            false
        }
    };
    let owned_row = |collection: &str| owned(StoredRecord::Row { collection });
    let in_group_db_tenant_scoped =
        |key: &str| extract_db_tenant_scoped_collection(key, tenant_id).is_some_and(owned_row);
    let in_group_db_scoped =
        |key: &str| extract_db_scoped_collection(key, tenant_id).is_some_and(owned_row);

    snap.documents_versioned
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    snap.indexes_versioned
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    // A sync frame's text homes on its collection, as the rows do.
    snap.synced_text
        .retain(|frame| owned_row(frame.collection.as_str()));
    snap.vectors.retain(|(k, _)| in_group_db_tenant_scoped(k));
    snap.vector_versions
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    snap.timeseries
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    // A backup keeps each catalog with its collection's rows, so restored
    // rows keep their series ids.
    snap.ts_series_catalogs
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    snap.flushed_ts_segments
        .retain(|b| in_group_db_scoped(&b.collection_key));
    snap.columnar_engines.retain(|(k, _)| in_group_db_scoped(k));
    snap.kv_tables.retain(|(k, _)| in_group_db_scoped(k));
    // surrogate_pk: the field is the bare collection name of the entry's database.
    snap.surrogate_pk.retain(|e| {
        let stored = QualifiedCollection::new(DatabaseId::new(e.database_id), &e.collection);
        owned_row(stored.as_str())
    });
    // An unparseable edge key has no determinable home; drop it from EVERY
    // node's retained set rather than duplicate it across all sources.
    snap.edges
        .retain(|(k, _)| StoredRecord::from_edge_key(k).is_some_and(owned));
    // A backup carries the edge versions a current read reaches. Its RESTORE
    // re-issues them, each applied at the restore's own ordinal, so the
    // versions a TRUNCATE hides, the cuts and the applied ordinals of the
    // source stay behind.
    snap.edge_hidden.clear();
    snap.edge_cuts.clear();
    snap.edge_applied.clear();
    // The RESTORE installs every vector node at its span, so the vector
    // history travels with its index. It re-issues the rows as new writes,
    // which rebuild the sparse and spatial indexes: their images stay behind.
    snap.sparse_vectors.clear();
    snap.spatial_indexes.clear();
    snap.spatial_srids
        .retain(|(k, _)| in_group_db_tenant_scoped(k));
    // A node's labels home by the node, whatever collection its edges live
    // in. The source of that home keeps them.
    let owned_node =
        |node: &str| RecordHomes::of(HomedRecord::NodeLabels { node }).owned_by(source_vshards);
    snap.node_labels
        .retain(|(_, _, node, _)| owned_node(node.as_str()));
    snap.node_label_versions
        .retain(|(_, _, node, _, _)| owned_node(node.as_str()));

    // CRDT (`crdt_state`): each entry carries its single collection. Keep it iff
    // that collection's vshard is in this source set — exactly one source node
    // (the collection's owner) retains each entry.
    snap.crdt_state
        .retain(|(_, _, collection, _)| owned_row(collection));
    snap.arrays.retain(|blob| {
        owned(StoredRecord::ArrayCells {
            array: &blob.array,
            vshard: blob.vshard,
        })
    });
    match failure.into_inner() {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "snapshot_keys_tests.rs"]
mod tests;
