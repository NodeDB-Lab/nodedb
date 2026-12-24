use super::super::store::tests::{chunk, session, wal};
use super::super::store::{RedoChunkLimits, RedoChunkStore};
use super::*;

fn store(wal: std::sync::Arc<crate::wal::WalManager>) -> RedoChunkStore {
    RedoChunkStore::new(
        wal,
        RedoChunkLimits {
            max_entry_bytes: 64 * 1024,
            max_open_bytes: 1 << 20,
            max_wal_floor_lag_bytes: 0,
        },
    )
}

fn queued(store: &RedoChunkStore) -> Vec<RedoStreamId> {
    store.queued_abandons().iter().map(|(s, _)| *s).collect()
}

/// A first chunk that applies after its stream's abandon opens the stream
/// and queues another abandon, which closes it.
#[tokio::test]
async fn a_first_chunk_after_its_abandon_queues_another_abandon() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(wal(&dir));
    let late = chunk(session(1), 0, 4, b"ab");
    let placement = late.placement;
    store
        .abandon(session(1), 77, placement)
        .await
        .expect("abandon");
    assert!(queued(&store).is_empty());

    store.apply_chunk(late).await.expect("chunk");
    assert_eq!(store.open_streams(), 1);
    assert_eq!(queued(&store), vec![session(1)]);
    let (_, target) = store.queued_abandons()[0];
    assert_eq!(target.vshard_id, placement.vshard_id);

    store
        .abandon(session(1), 78, placement)
        .await
        .expect("abandon");
    assert_eq!(store.open_streams(), 0);
    assert!(queued(&store).is_empty());
}

/// A stream no abandon named opens with nothing queued.
#[tokio::test]
async fn a_first_chunk_of_a_live_stream_queues_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(wal(&dir));
    store
        .abandon(session(1), 77, chunk(session(1), 0, 0, b"").placement)
        .await
        .expect("abandon");
    store
        .apply_chunk(chunk(session(2), 0, 4, b"ab"))
        .await
        .expect("chunk");
    assert!(queued(&store).is_empty());
}

/// A boot that finds a chunk after its stream's abandon queues another
/// abandon for the stream it opens.
#[tokio::test]
async fn boot_queues_the_abandon_of_a_reopened_stream() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let live = store(std::sync::Arc::clone(&wal));
    let late = chunk(session(1), 0, 4, b"ab");
    let placement = late.placement;
    live.abandon(session(1), 77, placement)
        .await
        .expect("abandon");
    live.apply_chunk(late).await.expect("chunk");
    live.apply_chunk(chunk(session(2), 0, 4, b"cd"))
        .await
        .expect("chunk");
    wal.sync().expect("sync");

    let rebuilt = store(std::sync::Arc::clone(&wal));
    rebuilt
        .rebuild(&wal.replay().expect("replay"))
        .expect("rebuild");
    assert_eq!(rebuilt.open_streams(), 2);
    assert_eq!(queued(&rebuilt), vec![session(1)]);
    let (_, target) = rebuilt.queued_abandons()[0];
    assert_eq!(target.tenant_id, placement.tenant_id);
    assert_eq!(target.vshard_id, placement.vshard_id);
}

#[test]
fn the_oldest_abandon_is_forgotten_past_the_bound() {
    let mut abandoned = AbandonedStreams::default();
    for key in 0..=MAX_REMEMBERED as u64 {
        abandoned.remember(session(key));
        abandoned.remember(session(key));
    }
    assert!(!abandoned.contains(&session(0)));
    assert!(abandoned.contains(&session(1)));
    assert!(abandoned.contains(&session(MAX_REMEMBERED as u64)));
    assert_eq!(abandoned.order.len(), MAX_REMEMBERED);
    assert_eq!(abandoned.known.len(), MAX_REMEMBERED);
}

#[test]
fn a_calvin_stream_is_not_remembered() {
    let stream = RedoStreamId::Calvin {
        vshard: 2,
        epoch: 1,
        position: 0,
        attempt: 0,
    };
    let mut abandoned = AbandonedStreams::default();
    abandoned.remember(stream);
    assert!(!abandoned.contains(&stream));
}
