use super::*;

#[test]
fn catalogs_and_stores_round_trip_through_their_images() {
    let dir = tempfile::tempdir().unwrap();
    let system = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    system.put_surrogate_hwm(4_242).unwrap();
    let cluster = nodedb_cluster::ClusterCatalog::open(&dir.path().join("cluster.redb")).unwrap();
    cluster.save_cluster_id(77).unwrap();
    let history = crate::event::scheduler::JobHistoryStore::open(dir.path()).unwrap();

    let captured = capture_node_state(
        dir.path(),
        &system,
        Some(&cluster),
        &[NodeRedbStore {
            component: SnapshotComponent::EventPlane,
            file_name: JOB_HISTORY_FILE,
            db: history.redb_database(),
        }],
    )
    .unwrap();
    let paths: Vec<_> = captured.files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "system.redb",
            "cluster.redb",
            "event_plane/job_history.redb"
        ]
    );
    drop((system, cluster, history));

    let target = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(target.path().join("event_plane")).unwrap();
    for file in &captured.files {
        std::fs::write(target.path().join(&file.path), &file.bytes).unwrap();
    }
    let system = SystemCatalog::open(&target.path().join("system.redb")).unwrap();
    assert_eq!(system.get_surrogate_hwm().unwrap(), 4_242);
    let cluster =
        nodedb_cluster::ClusterCatalog::open(&target.path().join("cluster.redb")).unwrap();
    assert_eq!(cluster.load_cluster_id().unwrap(), Some(77));
    assert!(crate::event::scheduler::JobHistoryStore::open(target.path()).is_ok());
}

/// Each store names its own file at open. A renamed file leaves the
/// capture reading a path that no longer exists.
#[test]
fn store_file_names_match_what_each_store_opens() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    let _dlq = crate::event::trigger::TriggerDlq::open(data).unwrap();
    let _offsets = crate::event::cdc::OffsetStore::open(data).unwrap();
    let _dedup = crate::event::cross_shard::CrossShardDedup::open(data).unwrap();
    let _xdlq = crate::event::cross_shard::CrossShardDlq::open(data).unwrap();
    let _history = crate::event::scheduler::JobHistoryStore::open(data).unwrap();
    let _mv = crate::event::streaming_mv::MvPersistence::open(data).unwrap();
    let _log = crate::control::array_sync::OriginOpLog::open(data).unwrap();
    let _acks = crate::control::array_sync::ArrayAckRegistry::open(data).unwrap();
    let _snaps = crate::control::array_sync::OriginSnapshotStore::open(data).unwrap();
    for file in [
        TRIGGER_DLQ_FILE,
        CONSUMER_OFFSETS_FILE,
        CROSS_SHARD_DEDUP_FILE,
        CROSS_SHARD_DLQ_FILE,
        JOB_HISTORY_FILE,
        MV_STATE_FILE,
    ] {
        assert!(data.join(EVENT_PLANE_DIR).join(file).is_file(), "{file}");
    }
    for file in [ARRAY_OP_LOG_FILE, ARRAY_ACKS_FILE, ARRAY_SNAPSHOTS_FILE] {
        assert!(data.join(ARRAY_SYNC_DIR).join(file).is_file(), "{file}");
    }
}

fn wal_key_file(dir: &Path) -> PathBuf {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let path = dir.join("wal.key");
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    file.write_all(&[0x24; 32]).unwrap();
    path
}

/// The captured signing root restores to the path the WAL reads, so the
/// restored node derives the same root the catalog fingerprint names.
#[test]
fn the_signing_root_restores_to_the_path_the_wal_opens() {
    let keys = tempfile::tempdir().unwrap();
    let key = wal_key_file(keys.path());
    let source = tempfile::tempdir().unwrap();
    let root = crate::wal::WalManager::open_encrypted(&source.path().join("wal"), false, &key)
        .unwrap()
        .crdt_signing_root()
        .unwrap()
        .unwrap();

    let mut files = Vec::new();
    capture_signing_root(source.path(), &mut files).unwrap();
    assert_eq!(files.len(), 1);
    let rel = crate::data::executor::snapshot::layout::check_restore_path(
        files[0].component,
        None,
        &files[0].path,
    )
    .unwrap();

    let target = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(target.path().join("wal")).unwrap();
    std::fs::write(target.path().join(&rel), &files[0].bytes).unwrap();
    let restored = crate::wal::WalManager::open_encrypted(&target.path().join("wal"), false, &key)
        .unwrap()
        .crdt_signing_root()
        .unwrap();
    assert_eq!(restored, Some(root));
}

#[test]
fn a_missing_signing_root_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    assert!(capture_signing_root(dir.path(), &mut Vec::new()).is_err());
}

#[test]
fn a_core_component_is_refused_as_a_node_store() {
    let dir = tempfile::tempdir().unwrap();
    let system = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    let other = redb::Database::create(dir.path().join("x.redb")).unwrap();
    let stores = [NodeRedbStore {
        component: SnapshotComponent::Kv,
        file_name: "x.redb",
        db: &other,
    }];
    assert!(capture_node_state(dir.path(), &system, None, &stores).is_err());
}
