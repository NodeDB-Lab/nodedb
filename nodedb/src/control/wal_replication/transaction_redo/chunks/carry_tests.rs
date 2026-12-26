use super::super::store::tests::{chunk, read_back, session, wal};
use super::super::store::{RedoChunkLimits, RedoChunkStore};

fn limits() -> RedoChunkLimits {
    RedoChunkLimits {
        max_entry_bytes: 64 * 1024,
        max_open_bytes: 1 << 20,
        max_wal_floor_lag_bytes: 0,
    }
}

/// A snapshot can cut a stream between two of its chunks. The follower holds
/// the part, and the chunks after the cut complete it.
#[tokio::test]
async fn a_stream_that_still_arrives_is_carried_and_completed() {
    let leader_dir = tempfile::tempdir().expect("tempdir");
    let leader = RedoChunkStore::new(wal(&leader_dir), limits());
    leader
        .apply_chunk(chunk(session(1), 0, 5, b"abc"))
        .await
        .expect("chunk");
    let carried = leader.capture_group(1).await.expect("capture");

    let follower_dir = tempfile::tempdir().expect("tempdir");
    let follower_wal = wal(&follower_dir);
    let follower = RedoChunkStore::new(std::sync::Arc::clone(&follower_wal), limits());
    follower.install_group(1, carried).await.expect("install");
    follower
        .apply_chunk(chunk(session(1), 1, 5, b"de"))
        .await
        .expect("chunk after the cut");
    let open = follower
        .take_for_final(&session(1))
        .expect("carried stream");
    assert_eq!(
        read_back(&follower_wal, &open, 2, 5).expect("whole"),
        b"abcde".to_vec()
    );
}

#[tokio::test]
async fn a_carried_stream_replaces_the_followers_streams_and_survives_a_rebuild() {
    let leader_dir = tempfile::tempdir().expect("tempdir");
    let leader = RedoChunkStore::new(wal(&leader_dir), limits());
    leader
        .apply_chunk(chunk(session(1), 0, 5, b"abc"))
        .await
        .expect("chunk");
    leader
        .apply_chunk(chunk(session(1), 1, 5, b"de"))
        .await
        .expect("chunk");
    let carried = leader.capture_group(1).await.expect("capture");
    assert_eq!(carried.len(), 1);

    let follower_dir = tempfile::tempdir().expect("tempdir");
    let follower_wal = wal(&follower_dir);
    let follower = RedoChunkStore::new(std::sync::Arc::clone(&follower_wal), limits());
    follower
        .apply_chunk(chunk(session(9), 0, 2, b"zz"))
        .await
        .expect("stale chunk");
    follower_wal
        .appender(0)
        .append_snapshot_installed(1)
        .expect("install marker");
    follower.install_group(1, carried).await.expect("install");
    assert!(follower.take_for_final(&session(9)).is_none());

    let rebuilt = RedoChunkStore::new(std::sync::Arc::clone(&follower_wal), limits());
    rebuilt
        .rebuild(&follower_wal.replay().expect("replay"))
        .expect("rebuild");
    assert!(rebuilt.take_for_final(&session(9)).is_none());
    let open = rebuilt.take_for_final(&session(1)).expect("carried stream");
    assert_eq!(
        read_back(&follower_wal, &open, 2, 5).expect("whole"),
        b"abcde".to_vec()
    );
    let live = follower
        .take_for_final(&session(1))
        .expect("installed stream");
    assert_eq!(
        read_back(&follower_wal, &live, 2, 5).expect("whole"),
        b"abcde".to_vec()
    );
}
