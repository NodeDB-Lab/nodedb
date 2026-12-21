use object_store::PutPayload;

use super::*;
use crate::storage::cold::ColdStorageConfig;

fn cold(dir: &std::path::Path) -> ColdStorage {
    ColdStorage::new(ColdStorageConfig {
        local_dir: Some(dir.to_path_buf()),
        ..Default::default()
    })
    .unwrap()
}

async fn put(cold: &ColdStorage, key: &str, bytes: &[u8]) {
    cold.object_store()
        .put(&ObjectPath::from(key), PutPayload::from(bytes.to_vec()))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_segment_without_a_marker_is_not_archived() {
    let dir = tempfile::tempdir().unwrap();
    let cold = cold(dir.path());
    let seg = dir.path().join("seg");
    for (first, bytes) in [(1u64, b"one".as_slice()), (11, b"two".as_slice())] {
        std::fs::write(&seg, bytes).unwrap();
        cold.upload_wal_segment(&seg, 4, "inc", first, &[])
            .await
            .unwrap();
    }
    put(
        &cold,
        &wal_archive_segment_key(cold.prefix(), 4, "inc", 21),
        b"three",
    )
    .await;

    let archive = Archive::list(&cold, 4, "inc").await.unwrap();
    let firsts: Vec<u64> = archive.segments().iter().map(|s| s.first_lsn).collect();
    assert_eq!(firsts, [1, 11]);
    assert_eq!(archive.containing(0), None);
    assert_eq!(archive.containing(1), Some(0));
    assert_eq!(archive.containing(15), Some(1));
    assert_eq!(archive.containing(99), Some(1));
    assert_eq!(archive.fetch(1).await.unwrap().bytes, b"two");
}

#[tokio::test]
async fn a_segment_that_matches_no_marker_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cold = cold(dir.path());
    let seg = dir.path().join("seg");
    std::fs::write(&seg, b"original").unwrap();
    cold.upload_wal_segment(&seg, 4, "inc", 1, &[])
        .await
        .unwrap();
    put(
        &cold,
        &wal_archive_segment_key(cold.prefix(), 4, "inc", 1),
        b"tampered",
    )
    .await;

    let archive = Archive::list(&cold, 4, "inc").await.unwrap();
    assert!(matches!(
        archive.fetch(0).await,
        Err(RestoreError::ChecksumMismatch { .. })
    ));
}
