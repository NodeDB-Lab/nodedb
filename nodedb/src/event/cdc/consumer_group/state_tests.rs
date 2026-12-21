use redb::{ReadableDatabase, ReadableTable};

use super::*;

#[test]
fn commit_and_read_offset() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "orders_stream", "analytics", 0, 100)
        .unwrap();
    store
        .commit_offset(database_id, 1, "orders_stream", "analytics", 1, 200)
        .unwrap();

    assert_eq!(
        store.get_offset(database_id, 1, "orders_stream", "analytics", 0),
        100
    );
    assert_eq!(
        store.get_offset(database_id, 1, "orders_stream", "analytics", 1),
        200
    );
    assert_eq!(
        store.get_offset(database_id, 1, "orders_stream", "analytics", 99),
        0
    ); // No offset yet.
}

#[test]
fn get_all_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "s", "g", 2, 200)
        .unwrap();
    store
        .commit_offset(database_id, 1, "s", "g", 0, 100)
        .unwrap();

    let offsets = store.get_all_offsets(database_id, 1, "s", "g");
    assert_eq!(offsets.len(), 2);
    assert_eq!(offsets[0].partition_id, 0); // Sorted.
    assert_eq!(offsets[0].committed_offset, CdcOffset::whole_index(100));
    assert_eq!(offsets[1].partition_id, 2);
    assert_eq!(offsets[1].committed_offset, CdcOffset::whole_index(200));
}

#[test]
fn delete_group_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "s", "g", 0, 100)
        .unwrap();
    store
        .commit_offset(database_id, 1, "s", "g", 1, 200)
        .unwrap();
    store.delete_group(database_id, 1, "s", "g").unwrap();

    assert_eq!(store.get_offset(database_id, 1, "s", "g", 0), 0);
    assert!(store.get_all_offsets(database_id, 1, "s", "g").is_empty());
}

#[test]
fn topic_offset_batch_cleanup_survives_restart_and_recreate() {
    let dir = tempfile::tempdir().unwrap();
    let database_id = DatabaseId::new(7);
    {
        let store = OffsetStore::open(dir.path()).unwrap();
        for stream in ["topic:events", "events"] {
            store
                .commit_offset(database_id, 1, stream, "analytics", 0, 100)
                .unwrap();
        }
        store
            .delete_groups(
                database_id,
                1,
                &[
                    ("topic:events".into(), "analytics".into()),
                    ("events".into(), "analytics".into()),
                ],
            )
            .unwrap();
    }
    let recreated = OffsetStore::open(dir.path()).unwrap();
    assert_eq!(
        recreated.get_offset(database_id, 1, "topic:events", "analytics", 0),
        0
    );
    // A recreated topic/group uses the same identity but cannot inherit a
    // cursor from the removed lifecycle.
    recreated
        .commit_offset(database_id, 1, "topic:events", "analytics", 0, 1)
        .unwrap();
    assert_eq!(
        recreated.get_offset(database_id, 1, "topic:events", "analytics", 0),
        1
    );
}

#[test]
fn survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let database_id = DatabaseId::new(7);
    {
        let store = OffsetStore::open(dir.path()).unwrap();
        store
            .commit_offset(database_id, 1, "s", "g", 5, 999)
            .unwrap();
    }
    let store = OffsetStore::open(dir.path()).unwrap();
    assert_eq!(store.get_offset(database_id, 1, "s", "g", 5), 999);
}

#[test]
fn independent_groups() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "s", "group_a", 0, 100)
        .unwrap();
    store
        .commit_offset(database_id, 1, "s", "group_b", 0, 500)
        .unwrap();

    assert_eq!(store.get_offset(database_id, 1, "s", "group_a", 0), 100);
    assert_eq!(store.get_offset(database_id, 1, "s", "group_b", 0), 500);
}

#[test]
fn offsets_are_isolated_by_database() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();
    let first_db = DatabaseId::new(7);
    let second_db = DatabaseId::new(8);

    store
        .commit_offset(first_db, 1, "orders", "analytics", 0, 100)
        .unwrap();
    store
        .commit_offset(second_db, 1, "orders", "analytics", 0, 200)
        .unwrap();

    assert_eq!(store.get_offset(first_db, 1, "orders", "analytics", 0), 100);
    assert_eq!(
        store.get_offset(second_db, 1, "orders", "analytics", 0),
        200
    );
}

/// A subsequent commit with a position strictly less than the currently
/// committed position must be rejected — otherwise the next poll will
/// redeliver already-acknowledged events and break exactly-once
/// semantics downstream.
#[test]
fn concurrent_commits_never_regress_durable_offset() {
    use std::sync::{Arc, Barrier};

    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(OffsetStore::open(dir.path()).unwrap());
    let barrier = Arc::new(Barrier::new(3));
    let high_store = Arc::clone(&store);
    let high_barrier = Arc::clone(&barrier);
    let high = std::thread::spawn(move || {
        high_barrier.wait();
        high_store.commit_offset(DatabaseId::new(7), 1, "s", "g", 0, 100)
    });
    let low_store = Arc::clone(&store);
    let low_barrier = Arc::clone(&barrier);
    let low = std::thread::spawn(move || {
        low_barrier.wait();
        low_store.commit_offset(DatabaseId::new(7), 1, "s", "g", 0, 1)
    });
    barrier.wait();
    let _ = high.join().unwrap();
    let _ = low.join().unwrap();

    assert_eq!(store.get_offset(DatabaseId::new(7), 1, "s", "g", 0), 100);
    drop(store);
    let reopened = OffsetStore::open(dir.path()).unwrap();
    assert_eq!(reopened.get_offset(DatabaseId::new(7), 1, "s", "g", 0), 100);
}

#[test]
fn commit_offset_rejects_regression() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "s", "g", 0, 1_000_000)
        .unwrap();

    let result = store.commit_offset(database_id, 1, "s", "g", 0, 1);
    assert!(
        result.is_err(),
        "offset regression (1 after 1_000_000) must be rejected; got {result:?}"
    );
    // Committed value must not have been overwritten.
    assert_eq!(
        store.get_offset(database_id, 1, "s", "g", 0),
        1_000_000,
        "rejected commit must not clobber the stored offset"
    );
}

#[test]
fn composite_offset_persists_and_rejects_sibling_regression() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();
    let database_id = DatabaseId::new(7);
    let offset = CdcOffset::new(100, 2);
    store
        .commit_offset(database_id, 1, "s", "g", 0, offset)
        .unwrap();
    let key = offset_key(database_id, 1, "s", "g", 0);
    let txn = store.db.begin_read().unwrap();
    let table = txn.open_table(OFFSETS).unwrap();
    assert_eq!(table.get(key.as_str()).unwrap().unwrap().value().len(), 24);
    assert!(
        store
            .commit_offset(database_id, 1, "s", "g", 0, CdcOffset::new(100, 1))
            .is_err()
    );
}

/// Committing the position already stored succeeds (idempotent retry).
/// Only strict regressions are rejected.
#[test]
fn commit_offset_same_index_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();

    let database_id = DatabaseId::new(7);
    store
        .commit_offset(database_id, 1, "s", "g", 0, 500)
        .unwrap();
    store
        .commit_offset(database_id, 1, "s", "g", 0, 500)
        .expect("re-committing the same index must be accepted");
    assert_eq!(store.get_offset(database_id, 1, "s", "g", 0), 500);
}

#[test]
fn advance_offsets_raises_and_never_regresses() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();
    let database_id = DatabaseId::new(7);
    store
        .advance_offsets(
            database_id,
            1,
            "s",
            "g",
            &[
                PartitionOffset::new(0, CdcOffset::new(10, 4)),
                PartitionOffset::new(1, CdcOffset::new(3, 2)),
            ],
        )
        .unwrap();
    // A replayed older commit leaves partition 0 alone and raises 1.
    store
        .advance_offsets(
            database_id,
            1,
            "s",
            "g",
            &[
                PartitionOffset::new(0, CdcOffset::new(9, 8)),
                PartitionOffset::new(1, CdcOffset::new(5, 2)),
            ],
        )
        .unwrap();
    drop(store);

    let store = OffsetStore::open(dir.path()).unwrap();
    assert_eq!(
        store.get_offset(database_id, 1, "s", "g", 0),
        CdcOffset::new(10, 4)
    );
    assert_eq!(
        store.get_offset(database_id, 1, "s", "g", 1),
        CdcOffset::new(5, 2)
    );
}

#[test]
fn consumed_offsets_track_latest_batch_and_clear_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::open(dir.path()).unwrap();
    let db = DatabaseId::new(7);

    assert!(store.get_consumed_offsets(db, 1, "s", "g").is_empty());

    store.record_consumed_offsets(db, 1, "s", "g", &[(0, CdcOffset::new(2, 1))]);
    // Subsequent batch overwrites the uncommitted consumed position.
    store.record_consumed_offsets(db, 1, "s", "g", &[(0, CdcOffset::new(1, 5))]);
    assert_eq!(
        store.get_consumed_offsets(db, 1, "s", "g"),
        vec![(0, CdcOffset::new(1, 5))]
    );

    store.delete_group(db, 1, "s", "g").unwrap();
    assert!(store.get_consumed_offsets(db, 1, "s", "g").is_empty());
}
