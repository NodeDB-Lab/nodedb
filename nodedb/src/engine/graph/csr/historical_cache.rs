// SPDX-License-Identifier: BUSL-1.1

//! CSRs of one collection, or of every collection of a tenant, at one
//! bitemporal cut, for `AS OF` graph reads and transaction-snapshot reads.
//!
//! The live CSR holds only the current edges. A read at an earlier system
//! time, or at a valid-time instant, walks a CSR built from the versioned
//! edge store at that cut. One Data Plane core owns one cache. It keeps the
//! most recently used CSRs, up to the graph tuning's
//! `max_historical_csr_cache_entries`.
//!
//! A CSR at a cut stays correct while no version at or below the cut changes.
//! Two rules keep a cached CSR correct:
//!
//! - A cut above the core's applied ordinal is built and answered, never
//!   cached: a write still to come on this core can land at or below it.
//! - Every change to a version at or below a cached cut drops that CSR: a
//!   version written at or below it, a version removed, a TRUNCATE cut
//!   installed or removed, a purge, a restore, a node-label version.
//!
//! Every node of a historical CSR takes its identity and labels at the cut:
//! each endpoint's surrogate from the edge version the cut resolves to, and
//! each node's labels from its node-label version at the cut. A node deleted
//! after the cut keeps both.

use nodedb_graph::CsrIndex;
use nodedb_mem::{EngineId, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};
use std::sync::Arc;

use crate::engine::graph::edge_store::EdgeStore;

/// The identity of one historical CSR.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HistoricalCsrKey {
    pub db: DatabaseId,
    pub tid: TenantId,
    /// The collection whose edges the CSR holds, or `None` for every
    /// collection of the tenant.
    pub collection: Option<String>,
    /// The system-time ordinal the CSR's edges are read at.
    pub cutoff_ordinal: i64,
    /// The valid-time instant every edge's valid time contains, or `None`.
    pub valid_at_ms: Option<i64>,
}

/// Where a CSR is built from.
pub struct HistoricalCsrSource<'a> {
    pub store: &'a EdgeStore,
    pub governor: &'a Arc<MemoryGovernor>,
    /// Every version this core will apply at or below this ordinal is
    /// already applied.
    pub applied_ordinal: i64,
    /// How many CSRs the cache keeps.
    pub max_entries: usize,
}

/// One core's historical CSRs, least recently used first.
#[derive(Default)]
pub struct HistoricalCsrCache {
    entries: Vec<(HistoricalCsrKey, CsrIndex)>,
    /// The last CSR built at a cut the cache does not keep. It answers the
    /// read that built it, and is replaced by the next such build.
    transient: Option<(HistoricalCsrKey, CsrIndex)>,
}

impl HistoricalCsrCache {
    /// The CSR of `key`, built from `source` when the cache has none. The
    /// build reserves its memory under the key's
    /// `(database, tenant, EngineId::Graph)` scope.
    pub fn get_or_build(
        &mut self,
        key: HistoricalCsrKey,
        source: HistoricalCsrSource<'_>,
    ) -> crate::Result<&CsrIndex> {
        if let Some(index) = self.entries.iter().position(|(k, _)| *k == key) {
            let entry = self.entries.remove(index);
            self.entries.push(entry);
            return self.newest_entry();
        }
        if !self.transient.as_ref().is_some_and(|(k, _)| *k == key) {
            let csr = build(&key, &source)?;
            if key.cutoff_ordinal <= source.applied_ordinal && source.max_entries > 0 {
                self.entries.push((key, csr));
                let excess = self.entries.len().saturating_sub(source.max_entries);
                self.entries.drain(..excess);
                return self.newest_entry();
            }
            self.transient = Some((key, csr));
        }
        match &self.transient {
            Some((_, csr)) => Ok(csr),
            None => Err(missing_after_build()),
        }
    }

    /// The CSR of `key` when the cache holds it.
    pub fn get(&self, key: &HistoricalCsrKey) -> Option<&CsrIndex> {
        self.entries
            .iter()
            .chain(self.transient.iter())
            .find(|(k, _)| k == key)
            .map(|(_, csr)| csr)
    }

    /// Drop every CSR of `collection` whose cut is at or above
    /// `system_from`: a version written there changes what the cut reads.
    pub fn note_version(
        &mut self,
        db: DatabaseId,
        tid: TenantId,
        collection: &str,
        system_from: i64,
    ) {
        self.drop_where(|k| {
            k.db == db && k.tid == tid && k.covers(collection) && k.cutoff_ordinal >= system_from
        });
    }

    /// Drop every CSR of `collection`.
    pub fn invalidate_collection(&mut self, db: DatabaseId, tid: TenantId, collection: &str) {
        self.drop_where(|k| k.db == db && k.tid == tid && k.covers(collection));
    }

    /// Drop every CSR of a `(database, tenant)`. Node labels are tenant-wide,
    /// so a node-label version drops the tenant's CSRs.
    pub fn invalidate_tenant(&mut self, db: DatabaseId, tid: TenantId) {
        self.drop_where(|k| k.db == db && k.tid == tid);
    }

    /// Drop every CSR whose cut is below `horizon`: a history purge at the
    /// horizon removed versions it read. A CSR at or above the horizon reads
    /// no removed version and stays.
    pub fn drop_below(&mut self, horizon: i64) {
        self.drop_where(|k| k.cutoff_ordinal < horizon);
    }

    /// Drop every CSR.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.transient = None;
    }

    /// Number of cached CSRs, the transient one excluded.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// No CSR is cached.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn drop_where(&mut self, stale: impl Fn(&HistoricalCsrKey) -> bool) {
        self.entries.retain(|(k, _)| !stale(k));
        if self.transient.as_ref().is_some_and(|(k, _)| stale(k)) {
            self.transient = None;
        }
    }

    /// The most recently used cached CSR.
    fn newest_entry(&self) -> crate::Result<&CsrIndex> {
        self.entries
            .last()
            .map(|(_, csr)| csr)
            .ok_or_else(missing_after_build)
    }
}

fn missing_after_build() -> crate::Error {
    crate::Error::Internal {
        detail: "historical CSR cache: no CSR after a build".into(),
    }
}

impl HistoricalCsrKey {
    /// Whether this CSR holds edges of `collection`.
    fn covers(&self, collection: &str) -> bool {
        self.collection
            .as_deref()
            .is_none_or(|own| own == collection)
    }

    /// The CSR's collection for an error message: `*` for every collection.
    pub fn collection_label(&self) -> &str {
        self.collection.as_deref().unwrap_or("*")
    }
}

/// Build the CSR of `key`: the edges at the cut, each tagged with its
/// collection, and every node's identity and labels at the cut.
fn build(key: &HistoricalCsrKey, source: &HistoricalCsrSource<'_>) -> crate::Result<CsrIndex> {
    let edges = match key.collection.as_deref() {
        Some(collection) => source.store.scan_collection_as_of(
            key.db.as_u64(),
            key.tid,
            collection,
            None,
            key.cutoff_ordinal,
            key.valid_at_ms,
        )?,
        None => source.store.scan_tenant_as_of(
            key.db.as_u64(),
            key.tid,
            key.cutoff_ordinal,
            key.valid_at_ms,
        )?,
    };
    let labels = source
        .store
        .node_labels_at(key.db, key.tid, key.cutoff_ordinal)?;
    let memory = ScopedMemory::new(
        Arc::clone(source.governor),
        key.db,
        key.tid,
        EngineId::Graph,
    );
    let mut csr = CsrIndex::new(memory);
    for edge in &edges {
        csr.add_node(&edge.src)?;
        csr.add_node(&edge.dst)?;
    }
    for (node, _) in &labels {
        csr.add_node(node)?;
    }
    for edge in &edges {
        csr.insert_record_edge_with_id(
            &edge.src,
            &edge.label,
            &edge.dst,
            &edge.edge_id,
            &edge.collection,
            &edge.properties,
        )?;
    }
    csr.compact()?;
    for edge in &edges {
        for (node, surrogate) in [
            (&edge.src, edge.src_surrogate),
            (&edge.dst, edge.dst_surrogate),
        ] {
            if let Some(surrogate) = surrogate {
                csr.set_node_surrogate(&edge.collection, node, surrogate);
            }
        }
    }
    for (node, node_labels) in &labels {
        for label in node_labels {
            if !csr.add_node_label(node, label)? {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "historical CSR of '{}' at ordinal {}: node '{node}' label '{label}' \
                         exceeds the distinct node-label limit",
                        key.collection_label(),
                        key.cutoff_ordinal
                    ),
                });
            }
        }
    }
    Ok(csr)
}

#[cfg(test)]
#[path = "historical_cache_tests.rs"]
mod tests;
