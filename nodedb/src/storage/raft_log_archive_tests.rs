use object_store::memory::InMemory;

use super::*;

fn wal_key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x11; 32]).unwrap()
}

fn chunk(first: u64, last: u64) -> ArchivedLogChunk {
    ArchivedLogChunk {
        group_id: 0,
        prev_term: 1,
        entries: (first..=last)
            .map(|index| ArchivedLogEntry {
                index,
                term: 2,
                data: index.to_le_bytes().to_vec(),
            })
            .collect(),
    }
}

fn life(timeline: u64, node_id: u64) -> ArchiveLife<'static> {
    ArchiveLife {
        timeline,
        node_id,
        incarnation: "inc",
    }
}

#[test]
fn names_round_trip() {
    let key = chunk_key("data/", life(7, 3), 5, 9);
    assert_eq!(
        key,
        "data/raft/t00000000000000000007/3/inc/\
         log-00000000000000000005-00000000000000000009.bin"
    );
    assert_eq!(
        parse_chunk_name(key.rsplit('/').next().unwrap()),
        Some((5, 9))
    );
    assert_eq!(parse_chunk_name("log-9-5.bin"), None);
    assert_eq!(parse_chunk_name("wal-1.seg"), None);
}

#[tokio::test]
async fn a_chunk_round_trips_and_refuses_another_key() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = chunk_key("data/", life(0, 3), 5, 9);
    let sealed = seal_chunk(&chunk(5, 9), &key, "node-3", &wal_key()).unwrap();
    put_chunk(&store, &key, sealed.clone()).await.unwrap();
    assert_eq!(
        fetch_chunk(&store, &key, &wal_key()).await.unwrap(),
        chunk(5, 9)
    );

    let moved = chunk_key("data/", life(0, 3), 10, 14);
    put_chunk(&store, &moved, sealed).await.unwrap();
    assert!(fetch_chunk(&store, &moved, &wal_key()).await.is_err());

    let listed = list_chunks(&store, "data/", life(0, 3)).await.unwrap();
    let ranges: Vec<(u64, u64)> = listed.iter().map(|c| (c.first, c.last)).collect();
    assert_eq!(ranges, [(5, 9), (10, 14)]);

    let other = chunk_key("data/", life(0, 4), 1, 4);
    put_chunk(
        &store,
        &other,
        seal_chunk(&chunk(1, 4), &other, "node-4", &wal_key()).unwrap(),
    )
    .await
    .unwrap();
    // Another timeline's objects never list with this one's.
    let branch = chunk_key("data/", life(9, 3), 1, 4);
    put_chunk(
        &store,
        &branch,
        seal_chunk(&chunk(1, 4), &branch, "node-3", &wal_key()).unwrap(),
    )
    .await
    .unwrap();
    let all = list_all_chunks(&store, "data/", 0).await.unwrap();
    let ranges: Vec<(u64, u64)> = all.iter().map(|c| (c.first, c.last)).collect();
    assert_eq!(ranges, [(1, 4), (5, 9), (10, 14)]);
}

#[tokio::test]
async fn frontiers_round_trip_beside_chunks_and_refuse_another_key() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = chunk_key("data/", life(0, 3), 1, 4);
    put_chunk(
        &store,
        &key,
        seal_chunk(&chunk(1, 4), &key, "node-3", &wal_key()).unwrap(),
    )
    .await
    .unwrap();
    let frontier = ArchiveFrontier {
        through: 4,
        stamped_through_ns: 77,
    };
    let key = frontier_key("data/", life(0, 3));
    put_frontier(&store, &key, frontier, "node-3", &wal_key())
        .await
        .unwrap();
    assert_eq!(
        fetch_all_frontiers(&store, "data/", 0, &wal_key())
            .await
            .unwrap(),
        [frontier]
    );
    assert!(
        fetch_all_frontiers(&store, "data/", 5, &wal_key())
            .await
            .unwrap()
            .is_empty(),
        "another timeline has its own frontiers"
    );
    let chunks = list_chunks(&store, "data/", life(0, 3)).await.unwrap();
    assert_eq!(chunks.len(), 1, "a frontier is not a chunk");

    let raw = store
        .get(&ObjectPath::from(key.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    put_chunk(&store, &frontier_key("data/", life(0, 4)), raw.to_vec())
        .await
        .unwrap();
    assert!(
        fetch_all_frontiers(&store, "data/", 0, &wal_key())
            .await
            .is_err(),
        "a frontier moved to another life fails to open"
    );
}
