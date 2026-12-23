// SPDX-License-Identifier: BUSL-1.1

//! Split a data-group snapshot into one share per owning Data-Plane core.
//!
//! Each core stores only the state its vShards home to, and reads route to
//! that owning core. A row installed on any other core is invisible to reads
//! and duplicated by later writes. Every section therefore routes with the
//! function its live writes route with:
//!
//! - collection-homed sections (documents, indexes, vectors, KV, columnar,
//!   timeseries, CRDT): the vShard of the collection's `(database, bare name)`
//!   key, the same key [`vshard_of_stored`] resolves;
//! - graph edges: dual-homed on `VShardId::from_key(src)` and
//!   `VShardId::from_key(dst)`, the homes an `EdgePut` is written to;
//! - node labels: homed on `VShardId::from_key(node)`, the home a label
//!   write is written to.
//!
//! The vShard → core step is the dispatcher's own [`VShardRouter`].

use nodedb_types::DatabaseId;

use crate::control::backup::snapshot_keys::vshard_of_stored;
use crate::control::router::vshard::VShardRouter;
use crate::engine::graph::edge_store::parse_versioned_edge_key;
use crate::types::{SurrogateBindEntry, TenantDataSnapshot, VShardId};

use super::error::SnapshotInstallError;

/// Longest key prefix an error carries. Keys hold user data.
const KEY_PREFIX_CHARS: usize = 32;

/// The local vShard → core map, captured once per install.
pub struct CoreMap {
    core_of: Vec<Option<usize>>,
    num_cores: usize,
}

impl CoreMap {
    /// Capture the dispatcher router's current map.
    pub fn from_router(router: &VShardRouter) -> Self {
        let core_of = (0..VShardId::COUNT)
            .map(|v| router.resolve(VShardId::new(v)))
            .collect();
        Self {
            core_of,
            num_cores: router.num_cores(),
        }
    }

    pub fn num_cores(&self) -> usize {
        self.num_cores
    }

    /// The core that owns `vshard`.
    pub fn core_of(&self, group_id: u64, vshard: u32) -> Result<usize, SnapshotInstallError> {
        self.core_of
            .get(vshard as usize)
            .copied()
            .flatten()
            .ok_or(SnapshotInstallError::NoCoreForVShard { group_id, vshard })
    }

    /// The core that owns the collection `stored` in `database_id`.
    pub fn collection_core(
        &self,
        group_id: u64,
        database_id: u64,
        stored: &str,
    ) -> Result<usize, SnapshotInstallError> {
        let vshard = vshard_of_stored(DatabaseId::new(database_id), stored)
            .map_err(|source| SnapshotInstallError::CollectionName { group_id, source })?;
        self.core_of(group_id, vshard)
    }
}

/// A snapshot split for install: one Data-Plane share per core, plus the
/// Control-Plane state the applier binds itself.
pub struct CoreShares {
    /// Index `i` is the share of core `i`.
    pub per_core: Vec<TenantDataSnapshot>,
    pub surrogate_pk: Vec<SurrogateBindEntry>,
    pub group_write_marks: Vec<(u64, u64, u8, String, u64)>,
    /// `(log_index, proposal_key)` of the committed entries the snapshot
    /// covers, for the propose-waiter window.
    pub proposal_keys: Vec<(u64, u64)>,
    /// Lowest index `proposal_keys` is complete from; `0` when complete.
    pub proposal_keys_complete_from: u64,
    /// The group's applied index the snapshot was captured at.
    pub cut_index: u64,
    /// The Event Plane lane state of the group's vShards.
    pub event_lane: crate::types::snapshot::GroupEventLane,
    /// The Calvin cut of the group's vShards.
    pub calvin: Option<crate::types::GroupCalvinCut>,
    /// The group's open chunked redo streams.
    pub redo_streams: Vec<crate::wal::CarriedRedoStream>,
}

/// `(database, collection)` of a `"{db}:{tid}:{collection}[:suffix]"` key.
/// The collection is the first `':'`- or `'\0'`-delimited token.
fn db_tenant_scoped(key: &str) -> Option<(u64, &str)> {
    let mut it = key.splitn(3, ':');
    let db = it.next()?.parse().ok()?;
    it.next()?.parse::<u64>().ok()?;
    let collection = it.next()?.split([':', '\u{0}']).next()?;
    (!collection.is_empty()).then_some((db, collection))
}

/// `(database, collection)` of a `"{db}:{tid}:{collection}"` key. The
/// collection is the whole remainder and can contain `':'`.
fn db_scoped(key: &str) -> Option<(u64, &str)> {
    let mut it = key.splitn(3, ':');
    let db = it.next()?.parse().ok()?;
    it.next()?.parse::<u64>().ok()?;
    let collection = it.next()?;
    (!collection.is_empty()).then_some((db, collection))
}

fn unroutable(group_id: u64, section: &'static str, key: &str) -> SnapshotInstallError {
    SnapshotInstallError::UnroutableKey {
        group_id,
        section,
        key_prefix: key.chars().take(KEY_PREFIX_CHARS).collect(),
    }
}

/// A string-keyed snapshot section: its `(key, value)` entries.
type KeyedSection = Vec<(String, Vec<u8>)>;

/// Selects one string-keyed section of a core's share.
type SectionOf = fn(&mut TenantDataSnapshot) -> &mut KeyedSection;

struct Splitter<'a> {
    group_id: u64,
    cores: &'a CoreMap,
    per_core: Vec<TenantDataSnapshot>,
}

impl Splitter<'_> {
    /// Route every entry of a string-keyed section to its collection's core.
    fn keyed(
        &mut self,
        section: &'static str,
        entries: KeyedSection,
        locate: fn(&str) -> Option<(u64, &str)>,
        field: SectionOf,
    ) -> Result<(), SnapshotInstallError> {
        for (key, value) in entries {
            let (db, collection) =
                locate(&key).ok_or_else(|| unroutable(self.group_id, section, &key))?;
            let core = self.cores.collection_core(self.group_id, db, collection)?;
            field(&mut self.per_core[core]).push((key, value));
        }
        Ok(())
    }

    /// The core a node's labels are stored on: its home vShard's.
    fn node_core(&self, node: &str) -> Result<usize, SnapshotInstallError> {
        self.cores
            .core_of(self.group_id, VShardId::from_key(node.as_bytes()).as_u32())
    }

    /// The cores an edge is stored on: the homes of its two endpoints.
    fn edge_cores(
        &self,
        section: &'static str,
        key: &str,
    ) -> Result<(usize, Option<usize>), SnapshotInstallError> {
        let (_, src, _, dst, _, _) =
            parse_versioned_edge_key(key).ok_or_else(|| unroutable(self.group_id, section, key))?;
        let src_core = self
            .cores
            .core_of(self.group_id, VShardId::from_key(src.as_bytes()).as_u32())?;
        let dst_core = self
            .cores
            .core_of(self.group_id, VShardId::from_key(dst.as_bytes()).as_u32())?;
        Ok((src_core, (dst_core != src_core).then_some(dst_core)))
    }
}

/// Split `snap` into one share per local core.
///
/// A key that names no routable collection or endpoint fails the split: a
/// row with no owner has no core it can be read back from.
pub fn split_by_core(
    group_id: u64,
    snap: TenantDataSnapshot,
    cores: &CoreMap,
) -> Result<CoreShares, SnapshotInstallError> {
    // Exhaustive destructure: a new section fails to compile here instead of
    // being dropped from the install.
    let TenantDataSnapshot {
        edges,
        vectors,
        kv_tables,
        crdt_state,
        crdt_constraints,
        timeseries,
        flushed_ts_segments,
        ts_series_catalogs,
        storage_conversions,
        maintained_indexes,
        columnar_engines,
        vector_params,
        index_configs,
        surrogate_pk,
        tenant_edges,
        edge_hidden,
        edge_cuts,
        edge_applied,
        tenant_edge_cuts,
        tenant_edge_applied,
        node_labels,
        node_label_versions,
        group_write_marks,
        group_proposal_keys,
        group_proposal_keys_complete_from,
        documents_versioned,
        synced_text,
        indexes_versioned,
        vector_multi_documents,
        vector_versions,
        sparse_vectors,
        spatial_indexes,
        // Each R-tree image carries its SRID.
        spatial_srids: _,
        arrays,
        // The install waits on the floor before it splits; no core reads it.
        metadata_floor: _,
        group_cut_index,
        group_event_lane,
        group_calvin,
        group_redo_streams,
    } = snap;

    let mut s = Splitter {
        group_id,
        cores,
        per_core: (0..cores.num_cores())
            .map(|_| TenantDataSnapshot::default())
            .collect(),
    };

    s.keyed(
        "documents_versioned",
        documents_versioned,
        db_tenant_scoped,
        |t| &mut t.documents_versioned,
    )?;
    s.keyed(
        "indexes_versioned",
        indexes_versioned,
        db_tenant_scoped,
        |t| &mut t.indexes_versioned,
    )?;
    s.keyed("vectors", vectors, db_tenant_scoped, |t| &mut t.vectors)?;
    // Membership goes to the core its index's rows go to, keyed alike.
    for (key, documents) in vector_multi_documents {
        let (db, collection) = db_tenant_scoped(&key)
            .ok_or_else(|| unroutable(group_id, "vector_multi_documents", &key))?;
        let core = cores.collection_core(group_id, db, collection)?;
        s.per_core[core]
            .vector_multi_documents
            .push((key, documents));
    }
    s.keyed("vector_versions", vector_versions, db_tenant_scoped, |t| {
        &mut t.vector_versions
    })?;
    s.keyed("sparse_vectors", sparse_vectors, db_tenant_scoped, |t| {
        &mut t.sparse_vectors
    })?;
    s.keyed("spatial_indexes", spatial_indexes, db_tenant_scoped, |t| {
        &mut t.spatial_indexes
    })?;
    s.keyed("vector_params", vector_params, db_tenant_scoped, |t| {
        &mut t.vector_params
    })?;
    s.keyed("index_configs", index_configs, db_tenant_scoped, |t| {
        &mut t.index_configs
    })?;
    s.keyed("timeseries", timeseries, db_tenant_scoped, |t| {
        &mut t.timeseries
    })?;
    // A catalog goes to the core its collection's rows go to.
    s.keyed(
        "ts_series_catalogs",
        ts_series_catalogs,
        db_tenant_scoped,
        |t| &mut t.ts_series_catalogs,
    )?;
    // A record goes to the core its collection's rows go to.
    s.keyed(
        "storage_conversions",
        storage_conversions,
        db_tenant_scoped,
        |t| &mut t.storage_conversions,
    )?;
    // A maintained index set goes to the core its collection's index rows
    // go to.
    s.keyed(
        "maintained_indexes",
        maintained_indexes,
        db_tenant_scoped,
        |t| &mut t.maintained_indexes,
    )?;
    s.keyed("kv_tables", kv_tables, db_scoped, |t| &mut t.kv_tables)?;
    s.keyed("columnar_engines", columnar_engines, db_scoped, |t| {
        &mut t.columnar_engines
    })?;

    for blob in flushed_ts_segments {
        let (db, collection) = db_scoped(&blob.collection_key)
            .ok_or_else(|| unroutable(group_id, "flushed_ts_segments", &blob.collection_key))?;
        let core = cores.collection_core(group_id, db, collection)?;
        s.per_core[core].flushed_ts_segments.push(blob);
    }

    for entry in crdt_state {
        let core = cores.collection_core(group_id, entry.0, &entry.2)?;
        s.per_core[core].crdt_state.push(entry);
    }

    for entry in crdt_constraints {
        let core = cores.collection_core(group_id, entry.database_id, &entry.collection)?;
        s.per_core[core].crdt_constraints.push(entry);
    }

    // A frame's text goes to the core its collection's rows go to.
    for entry in synced_text {
        let core = cores.collection_core(group_id, entry.database_id, &entry.collection)?;
        s.per_core[core].synced_text.push(entry);
    }

    for (key, value) in edges {
        let (first, second) = s.edge_cores("edges", &key)?;
        if let Some(second) = second {
            s.per_core[second].edges.push((key.clone(), value.clone()));
        }
        s.per_core[first].edges.push((key, value));
    }

    for blob in arrays {
        let core = cores.core_of(group_id, blob.vshard)?;
        s.per_core[core].arrays.push(blob);
    }

    for (db, tid, key, value) in tenant_edges {
        let (first, second) = s.edge_cores("tenant_edges", &key)?;
        if let Some(second) = second {
            s.per_core[second]
                .tenant_edges
                .push((db, tid, key.clone(), value.clone()));
        }
        s.per_core[first].tenant_edges.push((db, tid, key, value));
    }

    // A hidden version and an applied ordinal go where their edge goes.
    for (key, value) in edge_hidden {
        let (first, second) = s.edge_cores("edge_hidden", &key)?;
        if let Some(second) = second {
            s.per_core[second]
                .edge_hidden
                .push((key.clone(), value.clone()));
        }
        s.per_core[first].edge_hidden.push((key, value));
    }
    for (key, applied) in edge_applied {
        let (first, second) = s.edge_cores("edge_applied", &key)?;
        if let Some(second) = second {
            s.per_core[second].edge_applied.push((key.clone(), applied));
        }
        s.per_core[first].edge_applied.push((key, applied));
    }
    for (db, tid, key, applied) in tenant_edge_applied {
        let (first, second) = s.edge_cores("tenant_edge_applied", &key)?;
        if let Some(second) = second {
            s.per_core[second]
                .tenant_edge_applied
                .push((db, tid, key.clone(), applied));
        }
        s.per_core[first]
            .tenant_edge_applied
            .push((db, tid, key, applied));
    }
    // A node's labels go to the core of its home vShard, where every label
    // write of the node routes.
    for entry in node_labels {
        let core = s.node_core(&entry.2)?;
        s.per_core[core].node_labels.push(entry);
    }
    for entry in node_label_versions {
        let core = s.node_core(&entry.2)?;
        s.per_core[core].node_label_versions.push(entry);
    }
    // A cut covers every edge of its collection, on whichever core it lives.
    for share in &mut s.per_core {
        share.edge_cuts.extend(edge_cuts.iter().cloned());
        share
            .tenant_edge_cuts
            .extend(tenant_edge_cuts.iter().cloned());
    }

    Ok(CoreShares {
        per_core: s.per_core,
        surrogate_pk,
        group_write_marks,
        proposal_keys: group_proposal_keys,
        proposal_keys_complete_from: group_proposal_keys_complete_from,
        cut_index: group_cut_index,
        event_lane: group_event_lane,
        calvin: group_calvin,
        redo_streams: group_redo_streams,
    })
}

#[cfg(test)]
#[path = "split_tests.rs"]
mod tests;
