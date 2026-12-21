// SPDX-License-Identifier: BUSL-1.1

//! Origin-specific CSR rebuild from EdgeStore.

#[cfg(test)]
use nodedb_graph::CsrIndex;
use nodedb_graph::ShardedCsrIndex;
use nodedb_mem::EngineId;
use nodedb_mem::MemoryGovernor;
use nodedb_mem::ScopedMemory;
#[cfg(test)]
use nodedb_types::{DatabaseId, TenantId};
use std::sync::Arc;

use crate::engine::graph::edge_store::EdgeStore;

/// Rebuild the sharded CSR index from an EdgeStore at `system_as_of` (None =
/// current state).
pub fn rebuild_sharded_from_store(
    store: &EdgeStore,
    governor: Arc<MemoryGovernor>,
) -> crate::Result<ShardedCsrIndex> {
    rebuild_sharded_from_store_as_of(store, None, governor)
}

/// Rebuild the sharded CSR index from an EdgeStore using a specific
/// bitemporal cutoff.
///
/// `governor` scopes every rebuilt partition's memory to its own
/// `(DatabaseId, TenantId, EngineId::Graph)` — a rebuild spans many
/// tenants, so no single scope covers the whole sharded index.
pub fn rebuild_sharded_from_store_as_of(
    store: &EdgeStore,
    system_as_of: Option<i64>,
    governor: Arc<MemoryGovernor>,
) -> crate::Result<ShardedCsrIndex> {
    let mut sharded = ShardedCsrIndex::new();
    let all_edges = store.scan_all_edges_decoded(system_as_of)?;

    // First pass: materialize every (database, tenant, node) so isolated
    // endpoints get stable node ids before edge insertion.
    // EdgeRecord is (DatabaseId, TenantId, collection, src, label, dst, edge_id, props).
    for (db, tid, _collection, src, _label, dst, _edge_id, _props) in &all_edges {
        let memory = ScopedMemory::new(Arc::clone(&governor), *db, *tid, EngineId::Graph);
        let partition = sharded.get_or_create(*db, *tid, memory);
        partition
            .add_node(src)
            .map_err(|e| crate::Error::Internal {
                detail: format!("CSR rebuild (add src node): {e}"),
            })?;
        partition
            .add_node(dst)
            .map_err(|e| crate::Error::Internal {
                detail: format!("CSR rebuild (add dst node): {e}"),
            })?;
    }

    // Second pass: insert edges into their tenant's partition, tagged with
    // the collection they belong to. All collections' edges live in the same
    // per-tenant partition (nodes are shared), but each edge carries its
    // collection id so collection-scoped MATCH / RAG reads never cross
    // collection boundaries.
    for (db, tid, collection, src, label, dst, edge_id, props) in &all_edges {
        let memory = ScopedMemory::new(Arc::clone(&governor), *db, *tid, EngineId::Graph);
        let partition = sharded.get_or_create(*db, *tid, memory);
        partition
            .insert_record_edge_with_id(src, label, dst, edge_id, collection, props)
            .map_err(|e| crate::Error::Internal {
                detail: format!("CSR rebuild: {e}"),
            })?;
    }

    // Third pass: restore each node's global identity. Without this the rebuilt
    // index knows the graph's shape but binds no surrogate, so every
    // cross-engine read — which meets the other engines on the surrogate — sees
    // an empty graph side until live writes happen to rebind the nodes.
    // A binding whose partition holds no edges at all is skipped rather than
    // vivifying an empty partition: `set_node_surrogate` is a no-op for a name
    // the rebuild never interned, so the only effect would be a partition that
    // exists solely to be empty.
    for (db, tid, collection, node, raw) in store.scan_all_node_surrogates()? {
        if let Some(partition) = sharded.partition_mut(db, tid) {
            partition.set_node_surrogate(&collection, &node, nodedb_types::Surrogate::new(raw));
        }
    }

    if let Err(e) = sharded.compact_all() {
        tracing::warn!(
            layer = nodedb_types::diagnostic::DiagnosticLayer::Csr.as_str(),
            error = %e,
            "CSR compaction rejected by memory governor during rebuild; skipping"
        );
    }
    Ok(sharded)
}

/// Test shim: collapse the sharded rebuild into a single `CsrIndex`.
/// Used by test harnesses that insert under one tenant at a time.
#[cfg(test)]
pub fn rebuild_from_store(store: &EdgeStore) -> crate::Result<CsrIndex> {
    use std::collections::hash_map::Entry;

    let governor = crate::data::executor::core_loop::test_governor();
    let mut sharded = rebuild_sharded_from_store_as_of(store, None, governor.clone())?;
    let (db, tid) = sharded
        .iter()
        .map(|(key, _)| *key)
        .next()
        .unwrap_or((DatabaseId::DEFAULT, TenantId::new(0)));
    match sharded.entry(db, tid) {
        Entry::Occupied(entry) => Ok(entry.remove()),
        Entry::Vacant(_) => Ok(CsrIndex::new(ScopedMemory::new(
            governor,
            db,
            tid,
            EngineId::Graph,
        ))),
    }
}

#[cfg(test)]
#[path = "rebuild_tests.rs"]
mod tests;
