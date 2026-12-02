// SPDX-License-Identifier: BUSL-1.1

use std::sync::atomic::Ordering;

use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};

pub(in super::super) fn wal(dir: &tempfile::TempDir) -> Arc<WalManager> {
    Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal"))
}

pub(in super::super) fn session(key: u64) -> RedoStreamId {
    RedoStreamId::Session {
        vshard: 2,
        idempotency_key: key,
    }
}

pub(in super::super) fn chunk(
    stream: RedoStreamId,
    index: u32,
    len: u64,
    bytes: &[u8],
) -> ChunkApply {
    ChunkApply {
        group_id: 1,
        term: 3,
        apply_key: 100 + u64::from(index),
        placement: RedoChunkPlacement {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(2),
            database_id: DatabaseId::DEFAULT,
        },
        stream,
        index,
        len,
        bytes: bytes.to_vec(),
    }
}

/// The content of `open`, which must hold `count` chunks of `len`
/// bytes in all, read back from `wal` through its chunk references.
pub(in super::super) fn read_back(
    wal: &WalManager,
    open: &OpenStream,
    count: u32,
    len: u64,
) -> crate::Result<Vec<u8>> {
    let reference = open.stream_ref(count, len)?;
    wal.fetch_stream_content(&reference)?
        .ok_or_else(|| crate::Error::Internal {
            detail: format!("chunks of {:?} lie below the retained WAL", open.stream()),
        })
}

fn limits(max_open_bytes: u64) -> RedoChunkLimits {
    RedoChunkLimits {
        max_entry_bytes: 64 * 1024,
        max_open_bytes,
        max_wal_floor_lag_bytes: 0,
    }
}

#[tokio::test]
async fn chunks_reassemble_in_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    let stream = session(7);
    for (index, part) in [&b"abc"[..], b"def", b"g"].into_iter().enumerate() {
        store
            .apply_chunk(chunk(stream, index as u32, 7, part))
            .await
            .expect("chunk applies");
    }
    assert_eq!(store.open_streams(), 1);
    assert_eq!(store.open_bytes(), 7);
    let open = store.take_for_final(&stream).expect("open stream");
    let reference = open.stream_ref(3, 7).expect("references every chunk");
    let indexes: Vec<u32> = reference.chunks.iter().map(|chunk| chunk.index).collect();
    assert_eq!(indexes, vec![0, 1, 2]);
    // The stream holds no bytes: the content reads back from the WAL.
    let content = store
        .wal
        .fetch_stream_content(&reference)
        .expect("reads")
        .expect("records retained");
    assert_eq!(content, b"abcdefg".to_vec());
    assert_eq!(store.open_streams(), 0);
    // The floor holds the stream's first record until the stream drops.
    assert!(store.wal.floor_holds().lowest().is_some());
    drop(open);
    assert_eq!(store.wal.floor_holds().lowest(), None);
}

#[tokio::test]
async fn a_retired_stream_keeps_its_records_until_a_checkpoint_passes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    let stream = session(9);
    store
        .apply_chunk(chunk(stream, 0, 3, b"abc"))
        .await
        .expect("chunk applies");
    let open = store.take_for_final(&stream).expect("open stream");
    let first = open.hold.lsn();
    let past = store.wal.next_lsn();
    store.retire(open, past);
    // The guard dropped, but the checkpoint hold keeps the records.
    let holds = store.wal.floor_holds();
    assert_eq!(holds.lowest(), Some(first));
    // A checkpoint at `past` has not passed it yet.
    assert_eq!(holds.clamp(past), first);
    assert_eq!(holds.lowest(), Some(first));
    // A checkpoint past it releases the records.
    let beyond = Lsn::new(past.as_u64() + 1);
    assert_eq!(holds.clamp(beyond), beyond);
    assert_eq!(holds.lowest(), None);
}

#[tokio::test]
async fn a_missing_chunk_refuses_the_final_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    let stream = session(8);
    store
        .apply_chunk(chunk(stream, 0, 6, b"abc"))
        .await
        .expect("first chunk");
    let skipped = store.apply_chunk(chunk(stream, 2, 6, b"ghi")).await;
    assert!(matches!(
        skipped,
        Err(RedoChunkError::OutOfOrder {
            index: 2,
            expected: 1,
            ..
        })
    ));
    let open = store.take_for_final(&stream).expect("open stream");
    let refused = open.stream_ref(2, 6);
    assert!(matches!(refused, Err(RedoChunkError::Mismatch { .. })));
    let error = crate::Error::from(refused.expect_err("refused"));
    assert!(matches!(
        error,
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::RetryableRefusal { .. })
    ));
    // A later chunk of the taken stream finds no stream.
    assert!(matches!(
        store.apply_chunk(chunk(stream, 1, 6, b"def")).await,
        Err(RedoChunkError::NotOpen { .. })
    ));
}

#[tokio::test]
async fn a_new_stream_past_the_open_byte_cap_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(10));
    let until = Instant::now() + std::time::Duration::from_secs(60);
    store
        .admit_stream(session(1), 6, until)
        .expect("first stream fits");
    // A re-proposal of an admitted stream passes.
    store
        .admit_stream(session(1), 6, until)
        .expect("re-proposal passes");
    let refused = store.admit_stream(session(2), 5, until);
    assert!(matches!(
        refused,
        Err(RedoChunkError::StoreFull {
            open: 6,
            len: 5,
            cap: 10,
            ..
        })
    ));
    // The admitted stream applies, then finishes, and frees its bytes.
    store
        .apply_chunk(chunk(session(1), 0, 6, b"abcdef"))
        .await
        .expect("chunk");
    assert!(store.admit_stream(session(2), 5, until).is_err());
    drop(store.take_for_final(&session(1)));
    store
        .admit_stream(session(2), 5, until)
        .expect("room after the first stream closed");
    // An admission past its deadline counts no more.
    let other_dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&other_dir), limits(10));
    store
        .admit_stream(session(3), 10, Instant::now())
        .expect("fits");
    store
        .admit_stream(session(4), 10, until)
        .expect("the expired admission frees its bytes");
}

#[tokio::test]
async fn wal_floor_lag_backpressure_refuses_new_streams_and_recovers_on_release() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = wal(&dir);
    let metrics = Arc::new(SystemMetrics::new());
    let store = RedoChunkStore::new(
        Arc::clone(&wal),
        RedoChunkLimits {
            max_entry_bytes: 64 * 1024,
            max_open_bytes: 1 << 20,
            max_wal_floor_lag_bytes: 1,
        },
    )
    .with_metrics(Arc::clone(&metrics));

    let until = Instant::now() + std::time::Duration::from_secs(60);
    let s1 = session(10);
    // No floor holds yet -> admission passes and applies chunk 0 + holds floor.
    store.admit_stream(s1, 6, until).expect("no hold yet");
    store
        .apply_chunk(chunk(s1, 0, 6, b"abc"))
        .await
        .expect("chunk 0 applies");

    let stats = wal.wal_floor_stats();
    assert_eq!(stats.hold_count, 1);
    assert!(stats.retained_bytes >= 1);

    // Re-proposal of already-open stream passes; subsequent chunk index > 0 never refused.
    store
        .admit_stream(s1, 6, until)
        .expect("open stream re-proposal passes");
    store
        .apply_chunk(chunk(s1, 1, 6, b"def"))
        .await
        .expect("subsequent chunk applies on replica");

    // New stream is refused with WalFloorLagExceeded and increments metric.
    let refused = store.admit_stream(session(11), 3, until);
    assert!(matches!(
        refused,
        Err(RedoChunkError::WalFloorLagExceeded { cap: 1, .. })
    ));
    let err = crate::Error::from(refused.expect_err("refused"));
    assert!(matches!(
        err,
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::RetryableRefusal { .. })
    ));
    assert_eq!(
        metrics.wal_floor_backpressure_total.load(Ordering::Relaxed),
        1
    );

    // Release the held stream -> floor clears -> admission recovers.
    drop(store.take_for_final(&s1));
    assert_eq!(wal.wal_floor_stats().hold_count, 0);
    store
        .admit_stream(session(11), 3, until)
        .expect("new stream recovers after hold release");
}

#[tokio::test]
async fn a_later_term_drops_the_groups_earlier_streams() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    store
        .apply_chunk(chunk(session(1), 0, 4, b"ab"))
        .await
        .expect("chunk");
    let mut other_group = chunk(session(2), 0, 4, b"ab");
    other_group.group_id = 9;
    store.apply_chunk(other_group).await.expect("chunk");
    store.end_terms_before(1, 3);
    assert_eq!(store.open_streams(), 2);
    store.end_terms_before(1, 4);
    assert_eq!(store.open_streams(), 1);
    assert!(store.take_for_final(&session(2)).is_some());
}

#[tokio::test]
async fn an_applied_calvin_position_drops_every_attempt() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    for attempt in 0..2 {
        let stream = RedoStreamId::Calvin {
            vshard: 2,
            epoch: 5,
            position: 1,
            attempt,
        };
        store
            .apply_chunk(chunk(stream, 0, 2, b"ab"))
            .await
            .expect("chunk");
    }
    store.drop_calvin_position(CalvinPositionId {
        mirror_database: None,
        vshard: 2,
        epoch: 5,
        position: 1,
    });
    assert_eq!(store.open_streams(), 0);
}

#[tokio::test]
async fn a_mirror_position_keeps_a_local_stream_with_the_same_numbers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    let local = RedoStreamId::Calvin {
        vshard: 2,
        epoch: 5,
        position: 1,
        attempt: 0,
    };
    let mirrored = local.in_mirror(Some(1024));
    for stream in [local, mirrored] {
        store
            .apply_chunk(chunk(stream, 0, 2, b"ab"))
            .await
            .expect("chunk");
    }
    store.drop_calvin_position(CalvinPositionId {
        mirror_database: Some(1024),
        vshard: 2,
        epoch: 5,
        position: 1,
    });
    assert_eq!(store.open_streams(), 1);
    assert!(store.take_for_final(&local).is_some());
}

#[tokio::test]
async fn boot_drops_the_streams_of_applied_calvin_positions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = RedoChunkStore::new(wal(&dir), limits(1 << 20));
    let calvin = |position| RedoStreamId::Calvin {
        vshard: 2,
        epoch: 5,
        position,
        attempt: 0,
    };
    for position in [1, 2] {
        store
            .apply_chunk(chunk(calvin(position), 0, 2, b"ab"))
            .await
            .expect("chunk");
    }
    store
        .apply_chunk(chunk(session(7), 0, 2, b"ab"))
        .await
        .expect("chunk");

    store.drop_applied_calvin_streams(|at| (at.vshard, at.epoch, at.position) == (2, 5, 1));

    assert_eq!(store.open_streams(), 2);
    assert!(store.take_for_final(&calvin(1)).is_none());
    assert!(store.take_for_final(&calvin(2)).is_some());
    assert!(store.take_for_final(&session(7)).is_some());
}
