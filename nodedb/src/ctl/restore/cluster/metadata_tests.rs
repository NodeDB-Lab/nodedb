use nodedb_cluster::metadata_group::codec::encode_entry;
use nodedb_cluster::stamp_entry;

use super::*;
use crate::storage::cold::ColdStorageConfig;
use crate::storage::raft_log_archive::{
    ArchiveLife, ArchivedLogChunk, chunk_key, put_chunk, seal_chunk,
};

const W: u64 = 1_000;

fn wal_key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x21; 32]).unwrap()
}

fn entry(index: u64, data: Vec<u8>) -> ArchivedLogEntry {
    ArchivedLogEntry {
        index,
        term: 3,
        data,
    }
}

fn ddl(token: u64, stamp: Option<u64>) -> Vec<u8> {
    let bytes = encode_entry(&MetadataEntry::DdlPendingFinalize { token }).unwrap();
    match stamp {
        Some(stamp) => stamp_entry(&bytes, stamp),
        None => bytes,
    }
}

fn held(entries: Vec<ArchivedLogEntry>) -> ArchivedMetadata {
    ArchivedMetadata {
        entries: entries.into_iter().map(|e| (e.index, e)).collect(),
    }
}

/// Archive entries `first..=last` of `timeline` as node `node_id`. Each
/// entry's data names its timeline and index.
async fn archive(cold: &ColdStorage, timeline: u64, node_id: u64, first: u64, last: u64) {
    let life = ArchiveLife {
        timeline,
        node_id,
        incarnation: "inc",
    };
    let key = chunk_key(cold.prefix(), life, first, last);
    let chunk = ArchivedLogChunk {
        group_id: 0,
        prev_term: 3,
        entries: (first..=last)
            .map(|i| entry(i, vec![timeline as u8, i as u8]))
            .collect(),
    };
    let sealed = seal_chunk(&chunk, &key, "node", &wal_key()).unwrap();
    put_chunk(&cold.object_store(), &key, sealed).await.unwrap();
}

fn cold_in(dir: &tempfile::TempDir) -> ColdStorage {
    ColdStorage::new(ColdStorageConfig {
        local_dir: Some(dir.path().to_path_buf()),
        ..Default::default()
    })
    .unwrap()
}

#[tokio::test]
async fn every_life_serves_the_entries_and_a_hole_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let cold = cold_in(&dir);
    archive(&cold, 0, 1, 1, 4).await;
    archive(&cold, 0, 1, 8, 12).await;
    archive(&cold, 0, 2, 3, 9).await;

    let archived = fetch_metadata_after(&cold, &wal_key(), 0, 2).await.unwrap();
    let tail = archived.tail(2, 10).unwrap();
    let indexes: Vec<u64> = tail.entries.iter().map(|e| e.index).collect();
    assert_eq!(indexes, (3..=10).collect::<Vec<_>>());
    assert!(matches!(
        archived.tail(2, 14),
        Err(RestoreError::MetadataLogGap {
            from: 3,
            through: 14,
            missing: 13
        })
    ));
    assert!(
        archived.tail(7, 7).unwrap().entries.is_empty(),
        "a base at the point replays nothing"
    );
}

/// A restore branched timeline 5 off the root at index 6, from a base at
/// index 4. The restored log copies 5 and 6, and timeline 5 wrote its own
/// 7 through 10. The root went on to index 12. A fetch of timeline 5 takes
/// its own copies over the root's, the root only below them, and never
/// the root's own 7 through 12.
#[tokio::test]
async fn a_branched_timeline_takes_its_parent_only_through_the_branch() {
    let dir = tempfile::tempdir().unwrap();
    let cold = cold_in(&dir);
    archive(&cold, 0, 1, 1, 12).await;
    archive(&cold, 5, 1, 5, 10).await;
    crate::storage::metadata_timeline::put_branch(
        &cold.object_store(),
        cold.prefix(),
        crate::storage::metadata_timeline::TimelineBranch {
            timeline: 5,
            parent: 0,
            branch_index: 6,
        },
        "node-1",
        &wal_key(),
    )
    .await
    .unwrap();

    let child = fetch_metadata_after(&cold, &wal_key(), 5, 2).await.unwrap();
    let sources: Vec<(u64, u8)> = child
        .entries
        .values()
        .map(|e| (e.index, e.data[0]))
        .collect();
    assert_eq!(
        sources,
        [
            (3, 0),
            (4, 0),
            (5, 5),
            (6, 5),
            (7, 5),
            (8, 5),
            (9, 5),
            (10, 5)
        ]
    );
    let root = fetch_metadata_after(&cold, &wal_key(), 0, 8).await.unwrap();
    assert!(
        root.entries.values().all(|e| e.data[0] == 0),
        "the root's own history never takes a child's entries"
    );
    assert_eq!(root.entries.len(), 4);
}

/// A DDL issued after the watermark but applied before the point's entry
/// is dropped. So is every later write that depends on it: those carry
/// an HLC above the DDL's stamp.
#[test]
fn an_entry_stamped_at_or_after_the_watermark_is_dropped() {
    let point = stamp_entry(
        &encode_entry(&MetadataEntry::RestorePoint {
            hlc: W,
            created_at_ms: 9,
        })
        .unwrap(),
        W + 5,
    );
    let archived = held(vec![
        entry(5, ddl(1, Some(W - 1))),
        entry(6, ddl(2, Some(W))),
        entry(7, ddl(3, None)),
        entry(8, point),
    ]);
    assert_eq!(archived.first_dropped(8, W), Some(6));
    let (entries, points) = archived.tail(4, 8).unwrap().restored_entries(1 << 40, W);
    let kept: Vec<bool> = entries.iter().map(|e| !e.data.is_empty()).collect();
    assert_eq!(kept, [true, false, true, false]);
    assert!(entries.iter().all(|e| e.term == 1 << 40));
    assert_eq!(
        points,
        [StoredRestorePoint {
            id: 8,
            hlc: W,
            created_at_ms: 9
        }]
    );
}

#[test]
fn the_surrogate_ceiling_applies_every_later_step_in_log_order() {
    let reserve = |batch_size| {
        encode_entry(&MetadataEntry::SurrogateReserve {
            node_id: 1,
            request_id: 1,
            batch_size,
        })
        .unwrap()
    };
    let archived = held(vec![
        entry(3, reserve(10)),
        entry(
            5,
            encode_entry(&MetadataEntry::SurrogateAlloc { hwm: 40 }).unwrap(),
        ),
        entry(9, reserve(16)),
        entry(20, reserve(100)),
    ]);
    let log = archived.surrogates();
    assert_eq!(log.raised_to(), Some(40));
    assert_eq!(
        log.ceiling(30, 3),
        156,
        "the batches of 9 and 20 sit above the raise at 5"
    );
    assert_eq!(
        log.ceiling(40, 3),
        156,
        "a base that holds the raise ends at the same mark"
    );
    assert_eq!(
        log.ceiling(56, 9),
        156,
        "a base that holds batch 9 ends at the same mark"
    );
    assert_eq!(log.ceiling(0, 20), 40, "a raise above the mark wins");
    assert_eq!(log.ceiling(u32::MAX - 1, 3), u32::MAX);
}
