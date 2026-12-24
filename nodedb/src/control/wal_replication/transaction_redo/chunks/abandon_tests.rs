use super::super::store::tests::{chunk, session, wal};
use super::super::store::{RedoChunkLimits, RedoChunkStore};
use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};

fn target() -> RedoEntryTarget {
    RedoEntryTarget {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(2),
    }
}

#[tokio::test]
async fn a_queued_abandon_is_due_while_its_stream_is_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(
        wal(&dir),
        RedoChunkLimits {
            max_entry_bytes: 64 * 1024,
            max_open_bytes: 1 << 20,
            max_wal_floor_lag_bytes: 0,
        },
    );
    store
        .apply_chunk(chunk(session(1), 0, 4, b"ab"))
        .await
        .expect("chunk");
    store.queue_abandon(session(1), target());
    // A stream that never opened here is not due.
    store.queue_abandon(session(2), target());
    let due = store.due_abandons();
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].stream, session(1));
    assert_eq!((due[0].group_id, due[0].term, due[0].len), (1, 3, 4));
    // A later term of the group closes the stream, and its abandon with it.
    store.end_terms_before(1, 4);
    assert!(store.due_abandons().is_empty());
    // The unopened stream stays queued for the abandoner to propose, and
    // leaves once its abandon applies.
    let queued: Vec<_> = store.queued_abandons().iter().map(|(s, _)| *s).collect();
    assert_eq!(queued, vec![session(2)]);
    store.settle_abandon(&session(2));
    assert!(store.queued_abandons().is_empty());
    assert!(store.claim_abandoner());
    assert!(!store.claim_abandoner());
}

/// An installed snapshot can cover the abandon entry, so no apply takes the
/// stream out of the queue. A stream that is open keeps its abandon.
#[tokio::test]
async fn a_covered_abandon_leaves_the_queue_once_its_stream_is_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(
        wal(&dir),
        RedoChunkLimits {
            max_entry_bytes: 64 * 1024,
            max_open_bytes: 1 << 20,
            max_wal_floor_lag_bytes: 0,
        },
    );
    store
        .apply_chunk(chunk(session(1), 0, 4, b"ab"))
        .await
        .expect("chunk");
    for stream in [session(1), session(2)] {
        store.queue_abandon(stream, target());
        store.settle_closed_abandon(&stream);
    }
    let queued: Vec<_> = store.queued_abandons().iter().map(|(s, _)| *s).collect();
    assert_eq!(queued, [session(1)]);
}
