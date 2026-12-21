use super::*;
use crate::data::snapshot::SnapshotComponent;
use crate::storage::snapshot_writer::{CdcParams, chunk_path, create_base_snapshot_with};
use crate::types::replay_stamp::ReplayStamp;
use object_store::PutPayload;
use object_store::memory::InMemory;

/// Small enough that every image here spans several chunks.
const TINY_CHUNKS: CdcParams = CdcParams {
    min: 4,
    max: 16,
    mask_bits: 3,
};

fn key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0xA5; 32]).expect("test key")
}

fn file(component: SnapshotComponent, path: &str, bytes: &[u8]) -> SnapshotFile {
    SnapshotFile {
        component,
        path: path.into(),
        bytes: bytes.to_vec(),
    }
}

fn core_snapshot(core_id: usize, applied_high: u64) -> CoreSnapshot {
    CoreSnapshot {
        stamp: ReplayStamp::through(applied_high),
        files: vec![file(
            SnapshotComponent::Kv,
            &format!("kv-ckpt/core-{core_id}/MANIFEST"),
            &[core_id as u8; 40],
        )],
        dirs: Vec::new(),
    }
}

fn node() -> NodeSnapshot {
    NodeSnapshot {
        files: vec![
            file(SnapshotComponent::SystemCatalog, "system.redb", b"catalog"),
            file(
                SnapshotComponent::EventPlane,
                "event_plane/mv_state.redb",
                b"mv",
            ),
        ],
        metadata_applied_index: 0,
        metadata_captured_index: 0,
        metadata_timeline: 0,
    }
}

async fn write_snapshot(
    store: &Arc<dyn ObjectStore>,
    cores: Vec<CoreSnapshot>,
    cold_segments: &[String],
) -> (crate::storage::snapshot::SnapshotMeta, String) {
    let core_bytes = cores
        .iter()
        .enumerate()
        .map(|(id, snap)| (id, snap.to_bytes().unwrap()))
        .collect();
    create_base_snapshot_with(
        store,
        core_bytes,
        &node(),
        cold_segments,
        "test",
        Some(&key()),
        TINY_CHUNKS,
    )
    .await
    .unwrap()
}

fn source<'a>(
    prefix: &'a str,
    store: &'a Arc<dyn ObjectStore>,
    cold: Option<&'a Arc<dyn ObjectStore>>,
    key: &'a nodedb_wal::crypto::WalEncryptionKey,
) -> RestoreSource<'a> {
    RestoreSource {
        prefix,
        snapshot_store: store,
        cold_store: cold,
        encryption_key: key,
        wal_first_lsn: None,
    }
}

/// The `(from, upto)` range the restored core's consumer asks the WAL
/// for at boot, as the consumer computes it. `None` when it replays
/// nothing.
fn consumer_start(watermark: Lsn, recovered_through: Lsn) -> Option<(Lsn, Lsn)> {
    crate::event::consumer::recovery::Recovery::new(watermark, recovered_through)
        .next_range(Lsn::new(u64::MAX))
}

#[tokio::test]
async fn restore_seeds_each_core_watermark_at_its_floor() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 40), core_snapshot(1, 55)],
        &[],
    )
    .await;
    let k = key();
    for wal_first in [41, 30, 1] {
        let dir = tempfile::tempdir().unwrap();
        let mut src = source(&prefix, &store, None, &k);
        src.wal_first_lsn = Some(wal_first);
        execute_restore(dir.path(), &src).await.unwrap();

        let watermarks = WatermarkStore::open(dir.path()).unwrap();
        let manifest = load_manifest(&store, &prefix, &k).await.unwrap();
        for core_id in 0..manifest.num_cores {
            let core = load_core_snapshot(&store, &prefix, &manifest, core_id, &k)
                .await
                .unwrap();
            let watermark = watermarks.load(core_id).unwrap();
            assert_eq!(watermark, Lsn::new(core.replay_floor()), "core {core_id}");
            assert!(
                watermark.as_u64() + 1 >= wal_first,
                "core {core_id} resumes inside the restored WAL"
            );
        }
    }
}

#[tokio::test]
async fn a_wal_starting_above_the_floor_writes_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 40), core_snapshot(1, 55)],
        &[],
    )
    .await;
    let k = key();
    let dir = tempfile::tempdir().unwrap();
    let mut src = source(&prefix, &store, None, &k);
    src.wal_first_lsn = Some(42);

    assert!(execute_restore(dir.path(), &src).await.is_err());
    assert!(is_empty(dir.path()));
}

/// A base that stands alone leaves only the seed segment at
/// `applied_high + 1`. Every core's consumer starts at or above it,
/// including core 0, whose floor lies below the seed.
#[tokio::test]
async fn a_base_only_restore_lets_every_consumer_start() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 40), core_snapshot(1, 55)],
        &[],
    )
    .await;
    let k = key();
    let dir = tempfile::tempdir().unwrap();
    let result = execute_restore(dir.path(), &source(&prefix, &store, None, &k))
        .await
        .unwrap();
    let applied_high = result.applied_high_lsn.as_u64();
    assert!(applied_high > 0);

    let segments = nodedb_wal::segment::discover_segments(&dir.path().join("wal")).unwrap();
    let seed_first = segments[0].first_lsn;
    assert_eq!(seed_first, applied_high + 1);
    // The WAL resumes at the seed, so boot recovers through the LSN below.
    let recovered_through = Lsn::new(seed_first - 1);
    let watermarks = WatermarkStore::open(dir.path()).unwrap();
    for core_id in 0..result.cores_restored {
        let watermark = watermarks.load(core_id).unwrap();
        assert!(watermark.as_u64() + 1 >= seed_first, "core {core_id}");
        for through in [recovered_through, Lsn::new(seed_first + 10)] {
            if let Some((from, _)) = consumer_start(watermark, through) {
                nodedb_wal::segment::check_retained_floor(&segments, from.as_u64())
                    .unwrap_or_else(|e| panic!("core {core_id} start refused: {e}"));
            }
        }
    }
}

fn is_empty(dir: &Path) -> bool {
    std::fs::read_dir(dir).unwrap().next().is_none()
}

#[tokio::test]
async fn restore_reassembles_chunks_and_seeds_the_wal() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (meta, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 40), core_snapshot(1, 55)],
        &[],
    )
    .await;
    let manifest = load_manifest(&store, &prefix, &key()).await.unwrap();
    assert!(
        manifest.core_chunks.iter().all(|chunks| chunks.len() > 1),
        "each core image spans several chunks"
    );
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");

    let k = key();
    let result = execute_restore(&data_dir, &source(&prefix, &store, None, &k))
        .await
        .unwrap();
    assert_eq!(result.snapshot_id, meta.snapshot_id);
    assert_eq!(result.cores_restored, 2);
    assert_eq!(result.applied_high_lsn, Lsn::new(55));
    assert_eq!(result.replay_floor_lsn, Lsn::new(40));
    assert_eq!(
        std::fs::read(data_dir.join("system.redb")).unwrap(),
        b"catalog"
    );
    assert_eq!(
        std::fs::read(data_dir.join("event_plane/mv_state.redb")).unwrap(),
        b"mv"
    );
    assert_eq!(
        std::fs::read(data_dir.join("kv-ckpt/core-1/MANIFEST")).unwrap(),
        [1u8; 40]
    );

    let segments = nodedb_wal::segment::discover_segments(&data_dir.join("wal")).unwrap();
    assert_eq!(segments.len(), 1);
    assert_eq!(
        segments[0].first_lsn, 56,
        "the next LSN lies above every LSN the snapshot holds"
    );
}

#[tokio::test]
async fn restore_refuses_a_non_empty_directory() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(&store, vec![core_snapshot(0, 10)], &[]).await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("sparse.redb"), b"stale").unwrap();

    let k = key();
    match execute_restore(dir.path(), &source(&prefix, &store, None, &k)).await {
        Err(crate::Error::RestoreTargetNotEmpty { path }) => assert_eq!(path, dir.path()),
        other => panic!("expected RestoreTargetNotEmpty, got {other:?}"),
    }
    assert_eq!(
        std::fs::read(dir.path().join("sparse.redb")).unwrap(),
        b"stale",
        "a refused restore writes nothing"
    );
    assert!(!dir.path().join("wal").exists());
}

/// Core 0 and the node image are valid. Core 1 names another core's path.
/// Nothing is written, not even the valid images.
#[tokio::test]
async fn a_bad_path_in_a_later_core_writes_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut foreign = core_snapshot(1, 10);
    foreign.files[0].path = "kv-ckpt/core-0/other".into();
    let (_, prefix) = write_snapshot(&store, vec![core_snapshot(0, 10), foreign], &[]).await;
    let dir = tempfile::tempdir().unwrap();

    let k = key();
    assert!(
        execute_restore(dir.path(), &source(&prefix, &store, None, &k))
            .await
            .is_err()
    );
    assert!(is_empty(dir.path()));
}

#[tokio::test]
async fn a_corrupt_chunk_writes_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 10), core_snapshot(1, 12)],
        &[],
    )
    .await;
    let manifest = load_manifest(&store, &prefix, &key()).await.unwrap();
    let victim = &manifest.core_chunks[1][1].id;
    store
        .put(&chunk_path(victim), PutPayload::from(vec![0u8; 64]))
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();

    let k = key();
    assert!(
        execute_restore(dir.path(), &source(&prefix, &store, None, &k))
            .await
            .is_err()
    );
    assert!(is_empty(dir.path()));
}

/// Two chunks of one image swapped: each still authenticates as an
/// object, but not under the id it sits at.
#[tokio::test]
async fn swapped_chunks_are_refused() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(&store, vec![core_snapshot(0, 10)], &[]).await;
    let manifest = load_manifest(&store, &prefix, &key()).await.unwrap();
    let chunks = &manifest.core_chunks[0];
    let other = chunks
        .iter()
        .find(|chunk| chunk.id != chunks[0].id)
        .unwrap();
    let first = chunk_path(&chunks[0].id);
    let second = chunk_path(&other.id);
    let a = store.get(&first).await.unwrap().bytes().await.unwrap();
    let b = store.get(&second).await.unwrap().bytes().await.unwrap();
    store.put(&first, PutPayload::from(b)).await.unwrap();
    store.put(&second, PutPayload::from(a)).await.unwrap();

    assert!(
        load_core_snapshot(&store, &prefix, &manifest, 0, &key())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_file_where_another_needs_a_directory_writes_nothing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut clash = core_snapshot(0, 10);
    clash.files.push(file(
        SnapshotComponent::Kv,
        "kv-ckpt/core-0/MANIFEST/inner",
        b"x",
    ));
    let (_, prefix) = write_snapshot(&store, vec![clash], &[]).await;
    let dir = tempfile::tempdir().unwrap();

    let k = key();
    assert!(
        execute_restore(dir.path(), &source(&prefix, &store, None, &k))
            .await
            .is_err()
    );
    assert!(is_empty(dir.path()));
}

/// A write that fails part-way removes what the restore already wrote.
/// The clash reaches the write pass directly here, past pass 1.
#[tokio::test]
async fn a_failed_write_empties_the_directory() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut clash = core_snapshot(0, 10);
    clash.files.push(file(
        SnapshotComponent::Kv,
        "kv-ckpt/core-0/MANIFEST/inner",
        b"x",
    ));
    let (_, prefix) = write_snapshot(&store, vec![clash], &[]).await;
    let k = key();
    let src = source(&prefix, &store, None, &k);
    let manifest = load_manifest(&store, &prefix, &k).await.unwrap();
    let node = load_node_snapshot(&store, &manifest, &k).await.unwrap();
    let dir = tempfile::tempdir().unwrap();

    assert!(
        write_or_discard(dir.path(), &src, &manifest, &node)
            .await
            .is_err()
    );
    assert!(
        is_empty(dir.path()),
        "the node files written first are removed"
    );
}

#[tokio::test]
async fn cold_segments_must_exist_before_anything_is_written() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cold: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let segment = "cold/segments/seg-1".to_string();
    let (_, prefix) = write_snapshot(
        &store,
        vec![core_snapshot(0, 10)],
        std::slice::from_ref(&segment),
    )
    .await;
    let k = key();

    let dir = tempfile::tempdir().unwrap();
    assert!(
        execute_restore(dir.path(), &source(&prefix, &store, None, &k))
            .await
            .is_err()
    );
    assert!(
        execute_restore(dir.path(), &source(&prefix, &store, Some(&cold), &k))
            .await
            .is_err()
    );
    assert!(is_empty(dir.path()));

    cold.put(
        &ObjectPath::from(segment.as_str()),
        PutPayload::from(vec![1u8]),
    )
    .await
    .unwrap();
    execute_restore(dir.path(), &source(&prefix, &store, Some(&cold), &k))
        .await
        .unwrap();
}

#[tokio::test]
async fn the_wal_seed_is_discarded_by_name() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(&store, vec![core_snapshot(0, 30)], &[]).await;
    let dir = tempfile::tempdir().unwrap();
    let k = key();
    let result = execute_restore(dir.path(), &source(&prefix, &store, None, &k))
        .await
        .unwrap();
    let seed = dir.path().join(wal_segment_rel(31));
    assert!(seed.exists());

    discard_wal_seed(dir.path(), result.applied_high_lsn.as_u64()).unwrap();
    assert!(!seed.exists());
    assert!(
        discard_wal_seed(dir.path(), 30).is_err(),
        "a missing seed is an error"
    );
}

#[test]
fn destinations_refuse_duplicates_and_file_directory_clashes() {
    let mut set = DestinationSet::default();
    set.add(PathBuf::from("a/b")).unwrap();
    assert!(set.add(PathBuf::from("a/b")).is_err());
    assert!(set.add(PathBuf::from("a/b/c")).is_err());
    assert!(set.add(PathBuf::from("a")).is_err());
    set.add(PathBuf::from("a/c")).unwrap();
}

#[tokio::test]
async fn restore_persists_data_plane_cores_marker_and_guard_enforces_it() {
    use crate::bootstrap::data_plane_cores::{
        DATA_PLANE_CORES_FILE, check_or_record_data_plane_cores,
    };

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (_, prefix) = write_snapshot(
        &store,
        vec![
            core_snapshot(0, 10),
            core_snapshot(1, 20),
            core_snapshot(2, 30),
        ],
        &[],
    )
    .await;
    let k = key();
    let manifest = load_manifest(&store, &prefix, &k).await.unwrap();
    let dir = tempfile::tempdir().unwrap();

    execute_restore(dir.path(), &source(&prefix, &store, None, &k))
        .await
        .unwrap();

    assert_eq!(
        std::fs::read_to_string(dir.path().join(DATA_PLANE_CORES_FILE)).unwrap(),
        format!("{}\n", manifest.num_cores)
    );
    check_or_record_data_plane_cores(dir.path(), manifest.num_cores).unwrap();
    assert!(matches!(
        check_or_record_data_plane_cores(dir.path(), manifest.num_cores + 1),
        Err(crate::Error::Config { .. })
    ));
}
