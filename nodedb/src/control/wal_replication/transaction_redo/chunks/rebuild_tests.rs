use super::super::store::tests::{chunk, read_back, session, wal};
use super::super::store::{RedoChunkLimits, RedoChunkStore};
use super::*;

fn limits() -> RedoChunkLimits {
    RedoChunkLimits {
        max_entry_bytes: 64 * 1024,
        max_open_bytes: 1 << 20,
        max_wal_floor_lag_bytes: 0,
    }
}

#[tokio::test]
async fn boot_rebuilds_an_open_stream() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let live = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    let open = session(41);
    let finished = session(42);
    let abandoned = session(43);
    for (index, part) in [&b"abc"[..], b"de"].into_iter().enumerate() {
        live.apply_chunk(chunk(open, index as u32, 5, part))
            .await
            .expect("chunk");
    }
    live.apply_chunk(chunk(finished, 0, 2, b"xy"))
        .await
        .expect("chunk");
    live.apply_chunk(chunk(abandoned, 0, 2, b"zz"))
        .await
        .expect("chunk");
    // The finished stream's final entry appended a record under its key.
    wal.appender(42)
        .append_proposal_applied(
            crate::types::TenantId::new(1),
            crate::types::VShardId::new(2),
            crate::types::DatabaseId::DEFAULT,
        )
        .expect("final record");
    live.abandon(abandoned, 77, chunk(abandoned, 0, 0, b"").placement)
        .await
        .expect("abandon");
    wal.sync().expect("sync");

    let rebuilt = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    let stats = rebuilt
        .rebuild(&wal.replay().expect("replay"))
        .expect("rebuild");
    assert_eq!(stats, RebuildStats { open: 1, closed: 2 });
    let stream = rebuilt.take_for_final(&open).expect("open stream rebuilt");
    assert_eq!(
        read_back(&wal, &stream, 2, 5).expect("whole"),
        b"abcde".to_vec()
    );
    // The rebuilt stream names the same records the live one did.
    let live_open = live.take_for_final(&open).expect("live stream");
    assert_eq!(
        stream.stream_ref(2, 5).expect("ref"),
        live_open.stream_ref(2, 5).expect("ref")
    );
    assert!(rebuilt.take_for_final(&finished).is_none());
    assert!(rebuilt.take_for_final(&abandoned).is_none());
}

/// A stream whose final entry installed leaves a marker. The rebuild
/// keeps the marker's chunks until a checkpoint passes it, and drops the
/// stream from the open set.
#[tokio::test]
async fn boot_keeps_an_installed_markers_chunks_until_a_checkpoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let live = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    let stream = session(61);
    live.apply_chunk(chunk(stream, 0, 2, b"ab"))
        .await
        .expect("chunk");
    let open = live.take_for_final(&stream).expect("open stream");
    let reference = open.stream_ref(1, 2).expect("ref");
    let marker = wal
        .appender(61)
        .with_event_source(crate::event::EventSource::User)
        .append_transaction_redo(
            crate::types::TenantId::new(1),
            crate::types::VShardId::new(2),
            crate::types::DatabaseId::DEFAULT,
            &reference.marker(None, None, Vec::new()).expect("marker"),
        )
        .expect("marker record");
    drop(open);
    wal.sync().expect("sync");

    let rebuilt = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    rebuilt
        .rebuild(&wal.replay().expect("replay"))
        .expect("rebuild");
    assert!(rebuilt.take_for_final(&stream).is_none());
    assert_eq!(
        wal.floor_holds().lowest().map(|lsn| lsn.as_u64()),
        reference.first_lsn()
    );
    wal.truncate_before(Lsn::new(marker.as_u64() + 1))
        .expect("truncate");
    assert_eq!(wal.floor_holds().lowest(), None);
}

#[tokio::test]
async fn a_snapshot_install_drops_the_groups_earlier_streams() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let live = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    live.apply_chunk(chunk(session(5), 0, 2, b"ab"))
        .await
        .expect("chunk");
    wal.appender(0)
        .append_snapshot_installed(1)
        .expect("install marker");
    live.apply_chunk(chunk(session(6), 0, 2, b"cd"))
        .await
        .expect("chunk");
    wal.sync().expect("sync");

    let rebuilt = RedoChunkStore::new(std::sync::Arc::clone(&wal), limits());
    rebuilt
        .rebuild(&wal.replay().expect("replay"))
        .expect("rebuild");
    assert!(rebuilt.take_for_final(&session(5)).is_none());
    assert!(rebuilt.take_for_final(&session(6)).is_some());
}
