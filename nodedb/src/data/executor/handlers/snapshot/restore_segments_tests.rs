use std::sync::Arc;

use tempfile::TempDir;

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::types::TsFlushedPartitionBlob;
use nodedb_bridge::buffer::RingBuffer;

fn open_core(dir: &std::path::Path) -> CoreLoop {
    let hlc = Arc::new(nodedb_types::OrdinalClock::new());
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    drop(req_tx);
    drop(resp_rx);
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            hlc,
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open")
}

fn partition_meta(min_ts: i64) -> nodedb_types::timeseries::PartitionMeta {
    nodedb_types::timeseries::PartitionMeta {
        min_ts,
        max_ts: min_ts + 1,
        row_count: 1,
        size_bytes: 1,
        schema_version: 1,
        state: nodedb_types::timeseries::PartitionState::Sealed,
        interval_ms: 0,
        last_flushed_wal_lsn: 7,
        column_stats: std::collections::HashMap::new(),
        max_system_ts: 0,
        ended_at: None,
    }
}

fn blob(dir_name: &str, min_ts: i64) -> TsFlushedCollectionBlob {
    let meta = partition_meta(min_ts);
    let meta_bytes = zerompk::to_msgpack_vec(&meta).expect("encode meta");
    TsFlushedCollectionBlob {
        collection_key: "0:0:metrics".to_string(),
        partitions: vec![TsFlushedPartitionBlob {
            dir_name: dir_name.to_string(),
            meta_bytes,
            // Deliberately meta-first so an in-order write would publish
            // the commit marker before the column it describes.
            files: vec![
                (PARTITION_META.to_string(), b"new-meta".to_vec()),
                ("value.col".to_string(), b"new-col".to_vec()),
            ],
        }],
        cagg_image: Vec::new(),
        cagg_copy_image: Vec::new(),
    }
}

fn ts_dir(root: &std::path::Path) -> std::path::PathBuf {
    super::super::super::timeseries::paths::ts_collection_dir(root, 0, 0, "metrics")
}

fn names(dir: &std::path::Path) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(dir)
        .expect("read_dir")
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .collect();
    out.sort();
    out
}

/// The restore must land as a whole-directory swap: the previous
/// partition's files are gone, the snapshot's files are all present, and no
/// staging/backup scratch survives to be mistaken for a partition.
#[test]
fn replace_swaps_partition_atomically_and_leaves_no_scratch() {
    let root = TempDir::new().expect("tempdir");
    let mut core = open_core(root.path());

    let segment_dir = ts_dir(root.path());
    let partition_dir = segment_dir.join("ts-1_2");
    std::fs::create_dir_all(&partition_dir).expect("mkdir");
    std::fs::write(partition_dir.join("stale.col"), b"old").expect("write stale");
    std::fs::write(partition_dir.join(PARTITION_META), b"old-meta").expect("write old meta");

    // Remains of an earlier restore that died mid-swap.
    let leftover = segment_dir.join("restore-stage-ts-1_2");
    std::fs::create_dir_all(&leftover).expect("mkdir leftover");
    std::fs::write(leftover.join("junk"), b"junk").expect("write junk");

    core.restore_flushed_ts_segments(&[blob("ts-1_2", 1)], true)
        .expect("restore");

    assert_eq!(
        names(&partition_dir),
        vec![
            PARTITION_META.to_string(),
            TS_STAMP_FILE.to_string(),
            "value.col".to_string()
        ],
        "the swapped-in partition must hold exactly the snapshot's files and \
         the local stamp"
    );
    assert_eq!(
        std::fs::read(partition_dir.join("value.col")).expect("read col"),
        b"new-col"
    );
    assert_eq!(
        std::fs::read(partition_dir.join(PARTITION_META)).expect("read meta"),
        b"new-meta"
    );
    assert_eq!(
        names(&segment_dir),
        vec!["ts-1_2".to_string()],
        "no staging or backup directory may survive a successful restore"
    );
}

/// A restore into a collection with no existing partition still commits
/// through staging + rename, and the boot-visible directory only appears
/// once every file inside it is written.
#[test]
fn fresh_restore_publishes_a_complete_partition() {
    let root = TempDir::new().expect("tempdir");
    let mut core = open_core(root.path());

    core.restore_flushed_ts_segments(&[blob("ts-5_6", 5)], false)
        .expect("restore");

    let partition_dir = ts_dir(root.path()).join("ts-5_6");
    assert_eq!(
        names(&partition_dir),
        vec![
            PARTITION_META.to_string(),
            TS_STAMP_FILE.to_string(),
            "value.col".to_string()
        ]
    );
    // No staging file may be left inside the published dir.
    assert!(
        !names(&partition_dir).iter().any(|n| n.ends_with(".tmp")),
        "atomic write tmp files must be renamed away"
    );

    let key = (
        nodedb_types::DatabaseId::new(0),
        crate::types::TenantId::new(0),
        "metrics".to_string(),
    );
    let registry = core.ts_registries.get(&key).expect("registry registered");
    let partition_key = registry.key_of_dir("ts-5_6").expect("partition entry");
    assert_eq!(partition_key.min_ts, 5);
}

mod cagg {
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::timeseries::cagg_test_support::{
        COLLECTION, ROWS_A, TENANT, flush, host_def, ingest, register, totals,
    };
    use crate::engine::timeseries::continuous_agg::RefreshPolicy;
    use crate::types::{DatabaseId, TenantId};

    fn aggregated_source(dir: &std::path::Path) -> crate::data::executor::core_loop::CoreLoop {
        let (mut core, _tx, _rx) = make_core_with_dir(dir);
        register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        flush(&mut core);
        core
    }

    /// The image travels with the partitions it names, and the restore
    /// keeps their names, so the restored aggregate counts every row once.
    #[test]
    fn snapshot_image_and_partitions_restore_in_step() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = aggregated_source(source_dir.path());
        let blobs = source
            .capture_flushed_ts_segments(0, TenantId::new(TENANT))
            .expect("capture");
        assert_eq!(blobs.len(), 1);
        assert!(!blobs[0].cagg_image.is_empty());

        let target_dir = tempfile::tempdir().expect("tempdir");
        let (mut target, _tx, _rx) = make_core_with_dir(target_dir.path());
        register(&mut target, host_def("by_host", RefreshPolicy::OnFlush));
        target
            .restore_flushed_ts_segments(&blobs, true)
            .expect("restore");
        target.fold_pending_cagg_partitions(0);
        assert_eq!(totals(&target, "by_host"), (3, 111));
    }

    /// A collection whose raw partitions are gone still ships the
    /// buckets folded from them.
    #[test]
    fn snapshot_carries_history_beyond_raw_retention() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = aggregated_source(source_dir.path());
        let key = (
            DatabaseId::DEFAULT,
            TenantId::new(TENANT),
            COLLECTION.to_string(),
        );
        let names: Vec<String> = source
            .ts_registries
            .get(&key)
            .map(|r| r.iter().map(|(_, e)| e.dir_name.clone()).collect())
            .unwrap_or_default();
        source.ts_registries.remove(&key);
        let ts_dir = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
            source_dir.path(),
            0,
            TENANT,
            COLLECTION,
        );
        for name in &names {
            std::fs::remove_dir_all(ts_dir.join(name)).expect("remove partition");
        }
        source
            .continuous_agg_mgr
            .forget_partitions(0, TENANT, COLLECTION, &names);
        let blobs = source
            .capture_flushed_ts_segments(0, TenantId::new(TENANT))
            .expect("capture");
        assert_eq!(blobs.len(), 1);
        assert!(blobs[0].partitions.is_empty());

        let target_dir = tempfile::tempdir().expect("tempdir");
        let (mut target, _tx, _rx) = make_core_with_dir(target_dir.path());
        register(&mut target, host_def("by_host", RefreshPolicy::OnFlush));
        target
            .restore_flushed_ts_segments(&blobs, true)
            .expect("restore");
        target.fold_pending_cagg_partitions(0);
        assert_eq!(totals(&target, "by_host"), (3, 111));
    }

    /// A merge restore into an aggregate that already holds other
    /// partitions adds the snapshot's buckets once.
    #[test]
    fn merge_restore_adds_disjoint_history_once() {
        let source_dir = tempfile::tempdir().expect("tempdir");
        let mut source = aggregated_source(source_dir.path());
        let blobs = source
            .capture_flushed_ts_segments(0, TenantId::new(TENANT))
            .expect("capture");

        let target_dir = tempfile::tempdir().expect("tempdir");
        let (mut target, _tx, _rx) = make_core_with_dir(target_dir.path());
        register(&mut target, host_def("by_host", RefreshPolicy::OnFlush));
        target.fold_pending_cagg_partitions(0);
        target
            .restore_flushed_ts_segments(&blobs, false)
            .expect("restore");
        target.fold_pending_cagg_partitions(0);
        target.fold_pending_cagg_partitions(0);
        assert_eq!(totals(&target, "by_host"), (3, 111));
    }
}

/// An installed R-tree image names a row by a key the restored rows do not
/// derive. The columnar install indexes the row under its primary key and
/// drops the image's entry.
#[test]
fn a_columnar_restore_rekeys_an_installed_geometry_image() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;
    use nodedb_types::{DatabaseId, TenantId};

    use crate::data::executor::handlers::columnar_row_key::columnar_spatial_doc_id;
    use crate::engine::spatial::{RTree, RTreeEntry, TreeSrid};

    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("schema");
    let mut engine = nodedb_columnar::MutationEngine::new("geo".to_string(), schema);
    let mut keys = Vec::new();
    for id in ["a", "b"] {
        let row = [
            Value::String(id.into()),
            Value::String(r#"{"type":"Point","coordinates":[1.0,2.0]}"#.into()),
        ];
        engine.insert(&row, 1).expect("insert");
        let pk = engine.encode_pk_from_row(&row).expect("row key");
        keys.push(columnar_spatial_doc_id(&pk));
    }
    keys.sort();
    let snapshot = engine.export_snapshot(&[], &[]).expect("export");
    let bytes = zerompk::to_msgpack_vec(&snapshot).expect("encode");

    let (db, tenant) = (DatabaseId::DEFAULT, TenantId::new(1));
    let field_key = (db, tenant, "geo".to_string(), "loc".to_string());
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db,
        tenant,
        nodedb_mem::EngineId::Spatial,
    );
    let mut image = RTree::new(memory, TreeSrid::WGS84);
    image.insert(RTreeEntry {
        id: 1,
        bbox: nodedb_types::BoundingBox::new(1.0, 2.0, 1.0, 2.0),
    });
    core.spatial_indexes.insert(field_key.clone(), image);
    core.spatial_doc_map.insert(
        (db, tenant, "geo".to_string(), "loc".to_string(), 1),
        "a".to_string(),
    );

    core.restore_columnar_engines(&[("0:1:geo".to_string(), bytes)], true)
        .expect("restore");

    let mut held: Vec<String> = core.spatial_doc_map.values().cloned().collect();
    held.sort();
    assert_eq!(held, keys);
    assert_eq!(
        core.spatial_indexes.get(&field_key).map(RTree::len),
        Some(2)
    );
}
