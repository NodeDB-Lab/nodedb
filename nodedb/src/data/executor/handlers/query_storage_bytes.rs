// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::QueryStorageBytes`: this core's stored bytes per vShard, database
//! and tenant.
//!
//! The source of each engine's stored bytes:
//!
//! - document, strict document and full-text: the sparse file's persisted
//!   counter, the key and value bytes of every stored row version;
//! - graph edges: the edge store file's persisted counter, counted the same way;
//! - key-value: each hash table's resident bytes, history included;
//! - vector, sparse vector and spatial: each index's resident bytes, live and
//!   history;
//! - CRDT: each collection document's estimated state bytes;
//! - columnar: the encoded bytes of the flushed segments, plus the row-version
//!   stamps;
//! - timeseries: the on-disk bytes of every partition not deleted;
//! - array: the encoded tile bytes of the open segments, per placement vShard.
//!
//! Memtables do not count. The WAL holds their rows until a flush writes them.
//!
//! A collection counts when its home vShard is in the led set and routes to
//! this core. An array tile counts the same way by its placement vShard. Each
//! byte counts under the vShard that admits it, so the Control Plane can split
//! the answer by Raft group.
//!
//! Edges live on their endpoint keys' vShards, not on the collection home. The
//! edge counter splits each collection by the edge's two endpoint homes. A core
//! stores one copy for the homes that route to it. That copy counts under the
//! lowest of those homes, when that home is led. Every core-local copy then
//! counts once, whichever node leads which home.
//!
//! Every source keeps its size as writes land, so a call reads counters and
//! never scans rows.

use std::collections::{HashMap, HashSet};

use nodedb_types::timeseries::PartitionState;
use nodedb_types::{CollectionKey, DatabaseId, TenantId};

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::graph::edge_store::home_bytes::EdgeHomes;
use crate::types::{VShardId, core_for_vshard};

/// One answer row: `(vshard_id, database_id, tenant_id, stored bytes)`.
pub type TenantBytesRow = (u32, u64, u64, u64);

impl CoreLoop {
    /// `MetaOp::QueryStorageBytes`: answer this core's stored bytes per
    /// `(vshard, database, tenant)` against `led_vshards`.
    pub(in crate::data::executor) fn execute_query_storage_bytes(
        &self,
        task: &ExecutionTask,
        led_vshards: &[u32],
    ) -> Response {
        let rows = match self.led_storage_bytes(led_vshards) {
            Ok(rows) => rows,
            Err(e) => return self.response_error(task, e),
        };
        match response_codec::encode(&rows) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }

    /// This core's stored bytes per `(vshard, database, tenant)` of the
    /// collections `led_vshards` covers, in key order. A counter that does not read, or a
    /// stored name not in its database's stored form, fails the call.
    pub(in crate::data::executor) fn led_storage_bytes(
        &self,
        led_vshards: &[u32],
    ) -> crate::Result<Vec<TenantBytesRow>> {
        let mut tally = StorageTally {
            led: led_vshards.iter().copied().collect(),
            num_cores: self.redo_apply.num_cores,
            core_id: self.core_id,
            homes: HashMap::new(),
            totals: HashMap::new(),
        };
        if tally.led.is_empty() {
            return Ok(Vec::new());
        }

        for (database_id, tenant_id, collection, bytes) in self.sparse.storage_bytes_snapshot()? {
            tally.add_collection(database_id, tenant_id, &collection, bytes)?;
        }
        for row in self.edge_store.storage_bytes_snapshot()? {
            tally.add_edge_copy(row.database_id, row.tenant_id, row.homes, row.bytes);
        }
        for (database_id, tenant_id, collection, bytes) in self.kv_engine.collection_mem_usages() {
            tally.add_collection(
                DatabaseId::new(database_id),
                TenantId::new(tenant_id),
                collection,
                bytes,
            )?;
        }
        self.tally_indexes(&mut tally)?;
        self.tally_segments(&mut tally)?;
        for ((database_id, tenant_id), engine) in &self.crdt_engines {
            for (collection, bytes) in engine.collection_state_bytes() {
                tally.add_collection(*database_id, *tenant_id, collection, bytes)?;
            }
        }
        for (array, placements) in self.array_engine.placement_bytes_by_array() {
            for (placement, bytes) in placements {
                tally.add_placed(array.database_id, array.tenant_id, *placement, *bytes);
            }
        }
        Ok(tally.into_rows())
    }

    /// Vector, sparse-vector and spatial index bytes. A multi-vector index
    /// key `"{collection}:{field}"` counts under its collection.
    fn tally_indexes(&self, tally: &mut StorageTally) -> crate::Result<()> {
        for ((database_id, tenant_id, key), index) in &self.vector_collections {
            let collection = key.split_once(':').map_or(key.as_str(), |(head, _)| head);
            tally.add_collection(
                *database_id,
                *tenant_id,
                collection,
                index.resident_bytes() as u64,
            )?;
        }
        for ((database_id, tenant_id, collection, _), index) in &self.sparse_vector_indexes {
            tally.add_collection(
                *database_id,
                *tenant_id,
                collection,
                index.resident_bytes() as u64,
            )?;
        }
        for ((database_id, tenant_id, collection, _), rtree) in &self.spatial_indexes {
            tally.add_collection(
                *database_id,
                *tenant_id,
                collection,
                rtree.resident_bytes() as u64,
            )?;
        }
        Ok(())
    }

    /// Columnar segment and version-stamp bytes, and timeseries partition
    /// bytes.
    fn tally_segments(&self, tally: &mut StorageTally) -> crate::Result<()> {
        for ((database_id, tenant_id, collection), segments) in &self.columnar_flushed_segments {
            let bytes = segments.iter().fold(0u64, |sum, segment| {
                sum.saturating_add(segment.len() as u64)
            });
            tally.add_collection(*database_id, *tenant_id, collection, bytes)?;
        }
        for ((database_id, tenant_id, collection), engine) in &self.columnar_engines {
            tally.add_collection(
                *database_id,
                *tenant_id,
                collection,
                engine.version_memory_bytes() as u64,
            )?;
        }
        for ((database_id, tenant_id, collection), registry) in &self.ts_registries {
            let bytes = registry
                .iter()
                .filter(|(_, entry)| entry.meta.state != PartitionState::Deleted)
                .fold(0u64, |sum, (_, entry)| {
                    sum.saturating_add(entry.meta.size_bytes)
                });
            tally.add_collection(*database_id, *tenant_id, collection, bytes)?;
        }
        Ok(())
    }
}

/// The running sums of one call, and the home vShard of each collection seen.
struct StorageTally {
    /// Every vShard this node leads.
    led: HashSet<u32>,
    num_cores: usize,
    core_id: usize,
    /// Home vShard per database and stored collection name, computed once per
    /// call.
    homes: HashMap<DatabaseId, HashMap<String, u32>>,
    /// Bytes per `(vshard, database, tenant)`.
    totals: HashMap<(u32, u64, u64), u64>,
}

impl StorageTally {
    /// The home vShard of the stored collection name `stored` of `database_id`.
    fn home(&mut self, database_id: DatabaseId, stored: &str) -> crate::Result<u32> {
        let names = self.homes.entry(database_id).or_default();
        if let Some(home) = names.get(stored) {
            return Ok(*home);
        }
        let home = CollectionKey::from_qualified_str(database_id, stored)?
            .vshard()
            .as_u32();
        names.insert(stored.to_owned(), home);
        Ok(home)
    }

    /// Whether `vshard` is led by this node and routes to this core.
    fn counts_here(&self, vshard: u32) -> bool {
        self.led.contains(&vshard)
            && core_for_vshard(VShardId::new(vshard), self.num_cores) == self.core_id
    }

    fn add(&mut self, vshard: u32, database_id: DatabaseId, tenant_id: TenantId, bytes: u64) {
        let total = self
            .totals
            .entry((vshard, database_id.as_u64(), tenant_id.as_u64()))
            .or_insert(0);
        *total = total.saturating_add(bytes);
    }

    /// Count a collection-homed engine's `bytes` of `stored`.
    fn add_collection(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        stored: &str,
        bytes: u64,
    ) -> crate::Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let home = self.home(database_id, stored)?;
        if self.counts_here(home) {
            self.add(home, database_id, tenant_id, bytes);
        }
        Ok(())
    }

    /// Count this core's copy of the edge rows homed on `homes`. The copy
    /// counts under the lowest home that routes to this core, when that home
    /// is led.
    fn add_edge_copy(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        homes: EdgeHomes,
        bytes: u64,
    ) {
        let on_core = homes
            .iter()
            .find(|&home| core_for_vshard(VShardId::new(home), self.num_cores) == self.core_id);
        if let Some(home) = on_core
            && bytes > 0
            && self.led.contains(&home)
        {
            self.add(home, database_id, tenant_id, bytes);
        }
    }

    /// Count array tile bytes stored under `placement`.
    fn add_placed(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        placement: u32,
        bytes: u64,
    ) {
        if bytes > 0 && self.counts_here(placement) {
            self.add(placement, database_id, tenant_id, bytes);
        }
    }

    fn into_rows(self) -> Vec<TenantBytesRow> {
        let mut rows: Vec<TenantBytesRow> = self
            .totals
            .into_iter()
            .map(|((vshard, database_id, tenant_id), bytes)| {
                (vshard, database_id, tenant_id, bytes)
            })
            .collect();
        rows.sort_unstable();
        rows
    }
}

#[cfg(test)]
#[path = "query_storage_bytes_tests.rs"]
mod tests;
