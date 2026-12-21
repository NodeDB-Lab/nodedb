use std::sync::Arc;

use nodedb_bridge::buffer::RingBuffer;

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

fn open_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_request_tx, request_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (response_tx, _response_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            request_rx,
            response_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core loop");
    (core, dir)
}

/// A dropped collection leaves no quarantine record. A re-CREATE restarts
/// segment ids, and the record of an old id must not meet the new segment.
#[test]
fn a_clear_releases_the_collections_quarantine_records() {
    use crate::storage::quarantine::{CollectionScope, QuarantineRegistry, SegmentKey};

    let (mut core, _dir) = open_core();
    let registry = Arc::new(QuarantineRegistry::new());
    core.set_quarantine_registry(Arc::clone(&registry));
    let database = DatabaseId::DEFAULT;
    let tenant = TenantId::new(7);
    let segment = |collection: &str| SegmentKey::Columnar {
        scope: CollectionScope::new(database.as_u64(), tenant.as_u64(), collection),
        segment_id: 1,
    };
    for key in [segment("dropped"), segment("kept")] {
        registry.record_failure(key.clone(), "crc").expect("strike");
        registry.record_failure(key, "crc").expect_err("quarantine");
    }

    core.clear_collection_all_engines(
        database,
        tenant,
        "dropped",
        CollectionClear::Drop,
        true,
        true,
    )
    .expect("clear");

    assert!(!registry.is_quarantined(&segment("dropped")));
    assert!(registry.is_quarantined(&segment("kept")));
}

#[test]
fn full_clear_removes_encoded_derived_cache_entries() {
    let (mut core, _dir) = open_core();
    let database = DatabaseId::DEFAULT;
    let tenant = TenantId::new(1);

    core.aggregate_cache.insert(
        (database, tenant, "products\0count(*)".to_string()),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: vec![1],
        },
    );
    core.aggregate_cache.insert(
        (database, tenant, "products\0facet:brand".to_string()),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: vec![2],
        },
    );
    core.aggregate_cache.insert(
        (database, tenant, "other\0count(*)".to_string()),
        crate::data::executor::handlers::aggregate::AggregateCacheEntry {
            kv_epoch: 0,
            payload: vec![3],
        },
    );

    core.clear_collection_all_engines(
        database,
        tenant,
        "products",
        CollectionClear::Drop,
        true,
        true,
    )
    .expect("full collection clear");

    assert_eq!(core.aggregate_cache.len(), 1);
    assert!(
        core.aggregate_cache
            .contains_key(&(database, tenant, "other\0count(*)".to_string())),
        "collection-scoped clear must preserve another collection's cache"
    );
}

#[test]
fn clear_collection_evicts_csr_edges_surrogates_and_deleted_nodes() {
    use crate::engine::graph::edge_store::EdgeRef;

    let (mut core, _dir) = open_core();
    let database = DatabaseId::DEFAULT;
    let tenant = TenantId::new(1);
    let db = database.as_u64();
    let tid = tenant.as_u64();

    for coll in ["g", "other"] {
        core.edge_store
            .put_edge_versioned(
                EdgeRef::new(database, tenant, coll, "a", "k", "b"),
                b"{}",
                1,
                0,
                i64::MAX,
            )
            .expect("put edge");
        core.csr_partition_mut(db, tid)
            .add_edge_in_collection("a", "k", "b", coll)
            .expect("add csr edge");
    }
    core.csr_partition_mut(db, tid)
        .compact()
        .expect("compact csr");
    core.mark_node_deleted(db, tid, "g", "a");
    core.mark_node_deleted(db, tid, "other", "a");

    core.clear_collection_all_engines(database, tenant, "g", CollectionClear::Drop, true, true)
        .expect("clear collection g");

    let part = core.csr_partition(db, tid).expect("partition exists");
    assert_eq!(part.collection_id("g"), None);
    assert!(
        part.neighbors_in_collection("a", &[], nodedb_graph::Direction::Out, "g")
            .is_empty()
    );
    assert_eq!(
        part.neighbors_in_collection("a", &[], nodedb_graph::Direction::Out, "other"),
        vec![("k".to_string(), "b".to_string())]
    );
    assert!(!core.is_node_deleted(db, tid, "g", "a"));
    assert!(core.is_node_deleted(db, tid, "other", "a"));
}

#[test]
fn clear_collection_forgets_text_rebuild_so_recreate_rebuilds() {
    use crate::data::executor::handlers::control::reindex::RebuildTarget;
    use crate::data::executor::handlers::text_rebuild::ensure::TextRebuildOutcome;
    use nodedb_physical::physical_plan::TextRebuildProgress;

    let (mut core, _dir) = open_core();
    let database = DatabaseId::DEFAULT;
    let tenant = TenantId::new(1);
    let target = RebuildTarget {
        database_id: database,
        tenant_id: tenant,
        collection: "articles".to_string(),
    };
    let fields = vec!["body".to_string()];
    core.doc_configs.insert(
        (database, tenant, "articles".to_string()),
        crate::engine::document::store::CollectionConfig::new("articles"),
    );

    // Start a rebuild and mark it Installed.
    let first = core
        .ensure_text_rebuild(&target, fields.clone())
        .expect("first ensure_text_rebuild");
    let token = match first {
        TextRebuildProgress::Running { .. } => {
            // While running, calling ensure_text_rebuild again returns Running.
            let second = core
                .ensure_text_rebuild(&target, fields.clone())
                .expect("second ensure_text_rebuild");
            assert!(matches!(second, TextRebuildProgress::Running { .. }));
            // Simulate completion via note_text_rebuild_outcome by reading token from
            // the first pending_reindex entry.
            core.maintenance
                .pending_reindex
                .iter()
                .find_map(|p| {
                    match &p.build {
                    crate::data::executor::handlers::control::reindex::pending::PendingBuild::Fts {
                        token,
                        ..
                    } if p.target == target => Some(*token),
                    _ => None,
                }
                })
                .unwrap_or(1)
        }
        TextRebuildProgress::Installed { .. } => 0,
    };
    core.note_text_rebuild_outcome(
        &target,
        token,
        TextRebuildOutcome::Installed { replayed: 7 },
    );
    assert_eq!(
        core.maintenance.text_rebuilds.len(),
        1,
        "rebuild record must exist before drop"
    );

    // Drop the collection via clear_collection_all_engines.
    core.clear_collection_all_engines(
        database,
        tenant,
        "articles",
        CollectionClear::Drop,
        true,
        true,
    )
    .expect("clear collection");

    assert!(
        core.maintenance.text_rebuilds.is_empty(),
        "clear_collection_all_engines must forget text rebuild records"
    );

    // Re-creating and calling ensure_text_rebuild must not reuse the stale
    // Installed { replayed: 7 } record from the dropped collection.
    core.doc_configs.insert(
        (database, tenant, "articles".to_string()),
        crate::engine::document::store::CollectionConfig::new("articles"),
    );
    let after_drop = core
        .ensure_text_rebuild(&target, fields)
        .expect("ensure_text_rebuild after drop");
    assert!(
        !matches!(after_drop, TextRebuildProgress::Installed { replayed: 7 }),
        "must not reuse stale Installed record after drop, got {after_drop:?}"
    );
}
