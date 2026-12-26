use std::sync::Arc;

use tempfile::TempDir;

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::vector_checkpoint::{
    read_vector_manifest_at, vector_ckpt_dir, vector_ckpt_gen_dir,
};
use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::MetaOp;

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

/// A msgpack-encoded `TenantDataSnapshot` carrying one vector collection
/// entry under key `"0:0:emb"` (db=0, tenant=0, collection="emb").
fn vector_snapshot_bytes() -> Vec<u8> {
    let vectors: Vec<(u32, Vec<f32>, Option<nodedb_types::Surrogate>)> = vec![(
        0,
        vec![1.0, 2.0, 3.0],
        Some(nodedb_types::Surrogate::new(1)),
    )];
    let vectors_bytes = zerompk::to_msgpack_vec(&vectors).expect("encode vectors");
    let snap = crate::types::TenantDataSnapshot {
        vectors: vec![("0:0:emb".to_string(), vectors_bytes)],
        ..Default::default()
    };
    zerompk::to_msgpack_vec(&snap).expect("encode snapshot")
}

/// The Raft install-snapshot path (`replace_mode = true`) installs
/// vectors straight into the in-memory-only `vector_collections` map with
/// no WAL record. Its only durable copy is the checkpoint the install
/// takes before it answers — this proves the checkpoint happens
/// SYNCHRONOUSLY within the restore call, not on the next periodic
/// (5-minute) timer tick.
#[test]
fn raft_install_checkpoints_vectors_synchronously() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());

    let task = CoreLoop::replay_vector_task(
        crate::types::TenantId::new(0),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::CollectionKey::from_bare(nodedb_types::DatabaseId::DEFAULT, "emb").vshard(),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );

    let response = core.execute_restore_tenant_snapshot(
        &task,
        0,
        &vector_snapshot_bytes(),
        true, // replace_mode = true: the Raft-install signature.
        &[],
        &[],
    );
    assert_eq!(response.status, Status::Ok, "restore must succeed");

    // The checkpoint file must be PUBLISHED on disk immediately — no
    // periodic timer tick has run. Published means named by the manifest:
    // a generation nothing points at is not durable state.
    let ckpt_dir = vector_ckpt_dir(&core.data_dir, core.core_id);
    let manifest = read_vector_manifest_at(&ckpt_dir)
        .expect("the manifest must be readable")
        .expect("the restore must have published a generation synchronously");
    let gen_dir = vector_ckpt_gen_dir(&ckpt_dir, manifest.generation);
    let entries: Vec<_> = std::fs::read_dir(&gen_dir)
        .expect("the live generation dir must exist synchronously")
        .flatten()
        .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("ckpt"))
        .collect();
    assert_eq!(
        entries.len(),
        1,
        "the restored vector collection must be checkpointed to disk synchronously"
    );

    // Reopen a fresh CoreLoop against the same data_dir with zero WAL
    // records: `load_vector_checkpoints()` alone must restore the vector,
    // proving durability came from the synchronous checkpoint, not replay.
    drop(core);
    let mut reopened = open_core(dir.path());
    reopened
        .load_vector_checkpoints()
        .expect("load vector checkpoints");
    let key = CoreLoop::vector_index_key(0, 0, "emb", "");
    let restored = reopened
        .vector_collections
        .get(&key)
        .expect("checkpoint must restore the vector collection on reopen");
    assert_eq!(
        restored.len(),
        1,
        "the restored collection must contain the one vector"
    );
}

/// A tenant snapshot whose KV section holds `rows` in collection `kvt`,
/// with the task a Raft install dispatches it under.
fn kv_snapshot(
    rows: Vec<crate::engine::kv::hash_table::KvSnapshotRow>,
) -> (Vec<u8>, crate::data::executor::task::ExecutionTask) {
    kv_snapshot_table(crate::engine::kv::hash_table::KvSnapshotTable {
        rows,
        history: Vec::new(),
    })
}

/// A live snapshot row at ordinal `100`.
fn kv_row(
    key: &[u8],
    value: &[u8],
    expire_at_ms: u64,
    surrogate: u32,
) -> crate::engine::kv::hash_table::KvSnapshotRow {
    crate::engine::kv::hash_table::KvSnapshotRow {
        key: key.to_vec(),
        value: value.to_vec(),
        expire_at_ms,
        surrogate,
        sys_from: 100,
    }
}

/// A tenant snapshot whose KV section holds `table` in collection `kvt`,
/// with the task a Raft install dispatches it under.
fn kv_snapshot_table(
    table: crate::engine::kv::hash_table::KvSnapshotTable,
) -> (Vec<u8>, crate::data::executor::task::ExecutionTask) {
    let snap = crate::types::TenantDataSnapshot {
        kv_tables: vec![(
            "0:0:kvt".to_string(),
            zerompk::to_msgpack_vec(&table).expect("encode table"),
        )],
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot");
    let task = CoreLoop::replay_vector_task(
        crate::types::TenantId::new(0),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::CollectionKey::from_bare(nodedb_types::DatabaseId::DEFAULT, "kvt").vshard(),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );
    (bytes, task)
}

/// A KV row installed by a Raft snapshot keeps the surrogate the snapshot
/// carries, so a cross-engine lookup by surrogate finds it.
#[test]
fn a_snapshot_installed_kv_row_is_found_under_its_surrogate() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let (bytes, task) = kv_snapshot(vec![kv_row(b"alice", b"v", 0, 4242)]);

    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Ok, "restore must succeed");
    assert_eq!(
        core.kv_engine
            .key_for_surrogate(0, 0, "kvt", nodedb_types::Surrogate::new(4242)),
        Some(b"alice".to_vec())
    );
}

/// A snapshot install keeps every KV version at the ordinal the source
/// stamped: the live row, the version it replaced, and a deleted key's
/// version. A read at any cut answers as on the source.
#[test]
fn a_snapshot_install_keeps_kv_ordinals_and_history() {
    use crate::engine::kv::hash_table::{KvSnapshotKeyHistory, KvSnapshotTable, KvSnapshotVersion};
    use nodedb_types::SystemTimeScope;

    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let version = |sys_from, sys_to, value: &[u8], surrogate| KvSnapshotVersion {
        sys_from,
        sys_to,
        value: value.to_vec(),
        expire_at_ms: 0,
        surrogate,
    };
    let mut live = kv_row(b"k", b"new", 0, 7);
    live.sys_from = 500;
    let (bytes, task) = kv_snapshot_table(KvSnapshotTable {
        rows: vec![live],
        history: vec![
            KvSnapshotKeyHistory {
                key: b"k".to_vec(),
                versions: vec![version(100, 500, b"old", 7)],
            },
            KvSnapshotKeyHistory {
                key: b"gone".to_vec(),
                versions: vec![version(200, 300, b"x", 8)],
            },
        ],
    });

    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Ok, "restore must succeed");

    let at = |key: &[u8], ordinal: i64| {
        core.kv_engine
            .get_at(
                0,
                0,
                "kvt",
                key,
                SystemTimeScope::Pinned {
                    ordinal,
                    cut_marker: 0,
                },
                0,
            )
            .map(|(value, _)| value)
    };
    assert_eq!(at(b"k", 99), None);
    assert_eq!(at(b"k", 150), Some(b"old".to_vec()));
    assert_eq!(at(b"k", 499), Some(b"old".to_vec()));
    assert_eq!(at(b"k", 500), Some(b"new".to_vec()));
    assert_eq!(at(b"gone", 250), Some(b"x".to_vec()));
    assert_eq!(at(b"gone", 300), None);
    assert_eq!(
        core.kv_engine.export_snapshot(0, 0, "kvt"),
        Some(KvSnapshotTable {
            rows: vec![{
                let mut row = kv_row(b"k", b"new", 0, 7);
                row.sys_from = 500;
                row
            }],
            history: vec![
                KvSnapshotKeyHistory {
                    key: b"gone".to_vec(),
                    versions: vec![version(200, 300, b"x", 8)],
                },
                KvSnapshotKeyHistory {
                    key: b"k".to_vec(),
                    versions: vec![version(100, 500, b"old", 7)],
                },
            ],
        }),
        "a second snapshot of the installed table carries the same versions"
    );
}

/// A snapshot KV row that carries no surrogate fails the install instead
/// of installing a row no identity reaches.
#[test]
fn a_snapshot_kv_row_without_a_surrogate_fails_the_install() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let (bytes, task) = kv_snapshot(vec![kv_row(b"alice", b"v", 0, 0)]);

    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Error);
    assert_eq!(core.kv_engine.get(0, 0, "kvt", b"alice", 0), None);
}

/// KV has no store behind it and the install writes no WAL record, so a
/// reopened core with no WAL must find the installed row in the KV
/// checkpoint the install took before it answered.
#[test]
fn raft_install_checkpoints_kv_synchronously() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let (bytes, task) = kv_snapshot(vec![kv_row(b"k1", b"v1", 0, 11)]);

    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Ok, "restore must succeed");

    drop(core);
    let mut reopened = open_core(dir.path());
    reopened.load_kv_checkpoints().expect("load KV checkpoints");
    assert_eq!(
        reopened.kv_engine.get(0, 0, "kvt", b"k1", 0),
        Some(b"v1".to_vec()),
        "the installed KV row must survive a restart with no WAL"
    );
}

/// A one-vector multi-vector document installs as a multi-vector
/// document, so a later `MultiVectorDelete` finds and removes it.
#[test]
fn a_one_vector_multi_vector_document_installs_as_multi_vector() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let single = nodedb_types::Surrogate::new(1);
    let document = nodedb_types::Surrogate::new(9);
    let vectors: Vec<(u32, Vec<f32>, Option<nodedb_types::Surrogate>)> = vec![
        (0, vec![1.0, 0.0], Some(single)),
        (1, vec![0.0, 1.0], Some(document)),
    ];
    let snap = crate::types::TenantDataSnapshot {
        vectors: vec![(
            "0:0:emb".to_string(),
            zerompk::to_msgpack_vec(&vectors).expect("encode vectors"),
        )],
        vector_multi_documents: vec![("0:0:emb".to_string(), vec![document])],
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot");
    let task = CoreLoop::replay_vector_task(
        crate::types::TenantId::new(0),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::CollectionKey::from_bare(nodedb_types::DatabaseId::DEFAULT, "emb").vshard(),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );
    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Ok, "restore must succeed");

    let key = CoreLoop::vector_index_key(0, 0, "emb", "");
    let installed = core.vector_collections.get(&key).expect("index installed");
    assert_eq!(installed.multi_vector_documents(), vec![document]);
    assert_eq!(installed.live_count(), 2);

    let deleted = core.execute_multi_vector_delete(&task, 0, "emb", "", document);
    assert_eq!(deleted.status, Status::Ok);
    let remaining = core
        .vector_collections
        .get(&key)
        .map(|coll| coll.live_count());
    assert_eq!(
        remaining,
        Some(1),
        "the delete removes the one-vector document and keeps the single row"
    );
}

/// Every stored vector is bound, so a snapshot vector without a surrogate
/// fails the restore instead of installing an unbound row.
#[test]
fn a_snapshot_vector_without_a_surrogate_fails_the_restore() {
    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let vectors: Vec<(u32, Vec<f32>, Option<nodedb_types::Surrogate>)> =
        vec![(0, vec![1.0, 0.0], None)];
    let result = core.restore_vector_collection(super::super::engines::VectorInstall {
        database_id: 0,
        tenant_id: 0,
        coll_key: "emb",
        vectors,
        multi_documents: &std::collections::HashSet::new(),
        history: crate::types::VectorIndexHistory::default(),
        replace_mode: true,
    });
    assert!(result.is_err(), "an unbound snapshot vector is refused");
    let key = CoreLoop::vector_index_key(0, 0, "emb", "");
    assert!(
        !core.vector_collections.contains_key(&key),
        "a refused restore installs no collection"
    );
}

/// A merged Raft snapshot dispatches under db=0, tenant=0 while its
/// timeseries section carries a non-default database and non-zero tenant.
/// The install must rebuild that scope's enabled last-value cache.
#[test]
fn raft_snapshot_rebuilds_last_value_cache_for_non_default_scope() {
    use crate::engine::document::store::CollectionConfig;
    use crate::engine::timeseries::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    use nodedb_physical::physical_plan::TimeseriesSchema;

    let dir = TempDir::new().expect("tempdir");
    let mut core = open_core(dir.path());
    let db = nodedb_types::DatabaseId::new(1025);
    let tid = crate::types::TenantId::new(7);
    let coll = "1025/metrics".to_string();
    let key = (db, tid, coll.clone());

    let ts_schema = TimeseriesSchema {
        time_key: "ts".to_string(),
        columns: vec![
            ("ts".to_string(), "TIMESTAMP".to_string()),
            ("value".to_string(), "DOUBLE PRECISION".to_string()),
        ],
        partition_interval: "1d".to_string(),
        last_value_cache: true,
    };
    let mut cfg = CollectionConfig::new(&coll);
    cfg.timeseries = Some(Box::new(ts_schema));
    core.doc_configs.insert(key.clone(), cfg);

    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
            (
                nodedb_types::columnar::schema::TS_SERIES.into(),
                ColumnType::Int64,
            ),
            (
                nodedb_types::columnar::schema::TS_SYSTEM.into(),
                ColumnType::Int64,
            ),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(1_700_000_000_000),
            ColumnValue::Float64(42.5),
            ColumnValue::Int64(1),
            ColumnValue::Int64(10),
        ],
    )
    .expect("ingest");
    let ts_bytes = zerompk::to_msgpack_vec(&mt.export_snapshot()).expect("encode memtable");
    let snap = crate::types::TenantDataSnapshot {
        timeseries: vec![("1025:7:1025/metrics".to_string(), ts_bytes)],
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot");
    let task = CoreLoop::replay_vector_task(
        crate::types::TenantId::new(0),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::CollectionKey::from_qualified_str(db, &coll)
            .expect("qualified")
            .vshard(),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );
    let response = core.execute_restore_tenant_snapshot(&task, 0, &bytes, true, &[], &[]);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);

    let lvc = core
        .ts_last_value_caches
        .get(&key)
        .expect("last-value cache rebuilt for non-default scope");
    let entries: Vec<_> = lvc.all().map(|(_, e)| (e.ts, e.value)).collect();
    assert_eq!(entries, vec![(1_700_000_000_000, Some(42.5))]);
}
