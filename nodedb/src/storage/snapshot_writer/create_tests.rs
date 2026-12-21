use object_store::memory::InMemory;

use super::*;
use crate::data::snapshot::{CoreSnapshot, SnapshotComponent, SnapshotFile};
use crate::storage::snapshot_writer::{list_chunk_ids, load_core_snapshot, load_manifest};
use crate::types::replay_stamp::ReplayStamp;

const SMALL: CdcParams = CdcParams {
    min: 64,
    max: 1024,
    mask_bits: 7,
};

fn key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x3C; 32]).unwrap()
}

fn noise(len: usize) -> Vec<u8> {
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

fn core(bytes: Vec<u8>) -> CoreSnapshot {
    CoreSnapshot {
        stamp: ReplayStamp::through(9),
        files: vec![SnapshotFile {
            component: SnapshotComponent::Kv,
            path: "kv-ckpt/core-0/data".into(),
            bytes,
        }],
        dirs: Vec::new(),
    }
}

async fn write(
    store: &Arc<dyn ObjectStore>,
    image: &CoreSnapshot,
    parent: Option<u64>,
) -> (WrittenBase, BasePlan) {
    let key = key();
    let cores = vec![(0, image.to_bytes().unwrap())];
    let plan = BasePlan::new(cores, &NodeSnapshot::default(), Vec::new(), &key, SMALL).unwrap();
    let written = write_base_snapshot(store, &plan, parent, "n1", &key)
        .await
        .unwrap();
    (written, plan)
}

#[tokio::test]
async fn an_unchanged_second_base_uploads_no_new_chunks() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let image = core(noise(20_000));
    let (first, plan) = write(&store, &image, None).await;
    assert_eq!(first.meta.kind, SnapshotKind::Base);
    assert_eq!(first.meta.parent_id, None);
    assert!(first.uploads.uploaded > 10, "{:?}", first.uploads);
    let stored = list_chunk_ids(&store).await.unwrap().len();

    let (second, _) = write(&store, &image, Some(first.meta.snapshot_id)).await;
    assert_eq!(second.uploads.uploaded, 0, "{:?}", second.uploads);
    assert_eq!(second.uploads.uploaded_bytes, 0);
    assert_eq!(second.meta.kind, SnapshotKind::Delta);
    assert_eq!(second.meta.parent_id, Some(first.meta.snapshot_id));
    assert_eq!(list_chunk_ids(&store).await.unwrap().len(), stored);

    // The second manifest lists every chunk itself: it restores alone.
    let manifest = load_manifest(&store, &second.prefix, &key()).await.unwrap();
    assert_eq!(
        manifest.chunk_ids().count(),
        plan.core_chunks[0].refs.len() + 1
    );
    let loaded = load_core_snapshot(&store, &second.prefix, &manifest, 0, &key())
        .await
        .unwrap();
    assert_eq!(loaded, image);
}

#[tokio::test]
async fn a_small_change_uploads_only_the_changed_chunks() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut bytes = noise(40_000);
    let (first, plan) = write(&store, &core(bytes.clone()), None).await;
    let total = plan.core_chunks[0].refs.len() as u64;
    assert!(total > 30, "{total} chunks");

    bytes[20_000] ^= 0xFF;
    let changed = core(bytes);
    let (second, _) = write(&store, &changed, Some(first.meta.snapshot_id)).await;
    let uploads = second.uploads;
    assert!(
        (1..=3).contains(&uploads.uploaded),
        "one flipped byte re-uploads its chunk and at most its neighbours: {uploads:?}"
    );
    assert!(uploads.uploaded_bytes <= 3 * SMALL.max as u64);
    assert!(uploads.reused + 3 >= total, "{uploads:?} of {total}");

    let manifest = load_manifest(&store, &second.prefix, &key()).await.unwrap();
    let loaded = load_core_snapshot(&store, &second.prefix, &manifest, 0, &key())
        .await
        .unwrap();
    assert_eq!(loaded, changed);
}

#[tokio::test]
async fn a_base_reusing_no_stored_chunk_has_no_parent() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Repeated content inside one base is stored once, and is no reuse.
    // A run of one byte value holds no cut candidate, so it is cut at
    // `SMALL.max`. The first chunk also holds the image header. 5 000
    // bytes leave at least two whole chunks of the run, which are equal.
    let (alone, _) = write(&store, &core(vec![7; 5_000]), Some(99)).await;
    assert_eq!(alone.uploads.reused, 0, "{:?}", alone.uploads);
    assert_eq!(alone.meta.kind, SnapshotKind::Base);
    assert_eq!(alone.meta.parent_id, None);
    let manifest = load_manifest(&store, &alone.prefix, &key()).await.unwrap();
    assert!(manifest.chunk_ids().count() > list_chunk_ids(&store).await.unwrap().len());
}
