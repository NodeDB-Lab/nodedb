use super::super::store::tests::{chunk, session, wal};
use super::super::store::{RedoChunkLimits, RedoChunkStore};
use super::*;

fn limits() -> RedoChunkLimits {
    RedoChunkLimits {
        max_entry_bytes: 64 * 1024,
        max_open_bytes: 1 << 20,
        max_wal_floor_lag_bytes: 0,
    }
}

fn catalog(dir: &tempfile::TempDir) -> SystemCatalog {
    SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog")
}

#[tokio::test]
async fn leaving_a_group_drops_its_streams_and_releases_their_floor_holds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(&dir);
    let store = RedoChunkStore::new(wal(&dir), limits());
    // Group 1: one open stream and one parked stream.
    store
        .apply_chunk(chunk(session(1), 0, 4, b"ab"))
        .await
        .expect("chunk");
    store
        .apply_chunk(chunk(session(2), 0, 2, b"cd"))
        .await
        .expect("chunk");
    let failed = store.take_for_final(&session(2)).expect("open stream");
    store.park(failed);
    // Group 9 stays hosted.
    let mut kept = chunk(session(3), 0, 4, b"ef");
    kept.group_id = 9;
    store.apply_chunk(kept).await.expect("chunk");
    assert_eq!(store.open_streams(), 2);

    let dropped = store
        .drop_unhosted_groups(|group_id| group_id == 9, &catalog)
        .expect("drop");
    assert_eq!(dropped, 1);
    assert_eq!(store.open_streams(), 1);
    assert!(store.take_for_final(&session(1)).is_none());
    // Only the hosted group's stream holds the floor.
    assert!(store.wal.floor_holds().lowest().is_some());
    drop(
        store
            .take_for_final(&session(3))
            .expect("the hosted stream stays"),
    );
    assert_eq!(store.wal.floor_holds().lowest(), None);
}

/// A remount of a group that lost a stream resumes a log that can name
/// the stream. The group owes a snapshot install, durably, and a hosted
/// group owes nothing.
#[tokio::test]
async fn dropping_a_groups_streams_records_its_snapshot_requirement() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = catalog(&dir);
    let store = RedoChunkStore::new(wal(&dir), limits());
    assert_eq!(
        store
            .drop_unhosted_groups(|_| false, &catalog)
            .expect("drop"),
        0
    );
    assert!(
        store.owed_groups().is_empty(),
        "a group with no stream owes nothing"
    );

    store
        .apply_chunk(chunk(session(1), 0, 4, b"ab"))
        .await
        .expect("chunk");
    let failed = store.take_for_final(&session(1)).expect("open stream");
    store.park(failed);
    let mut kept = chunk(session(3), 0, 4, b"ef");
    kept.group_id = 9;
    store.apply_chunk(kept).await.expect("chunk");

    store
        .drop_unhosted_groups(|group_id| group_id == 9, &catalog)
        .expect("drop");
    assert!(store.owes_snapshot(1), "a parked stream's group owes one");
    assert!(!store.owes_snapshot(9));
    assert_eq!(catalog.load_redo_snapshot_owed().expect("load"), vec![1]);
}
