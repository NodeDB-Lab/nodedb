use nodedb_cluster::{MetadataApplier, MetadataEntry, encode_entry};

use super::super::test_fixture::{applier_with_shared_at, cluster_applier_with_shared_at};

/// A failed hwm persist stops the entry. The re-delivered entry persists
/// and applies.
#[tokio::test(flavor = "multi_thread")]
async fn surrogate_hwm_persist_error_stops_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (applier, state) = applier_with_shared_at(dir.path(), "test.wal");
    let entry = encode_entry(&MetadataEntry::SurrogateAlloc { hwm: 500 }).unwrap();
    let catalog = state.credentials.catalog();

    catalog.fail_next_surrogate_write_for_test();
    assert_eq!(applier.apply(&[(3, entry.clone())]).await, 0);

    assert_eq!(applier.apply(&[(3, entry)]).await, 3);
    assert!(catalog.get_surrogate_hwm().unwrap() >= 500);
}

/// A reserve whose persist failed keeps its carve. The re-delivered entry
/// persists it and hands that exact batch to the allocator waiting on it.
#[tokio::test(flavor = "multi_thread")]
async fn reserve_redelivery_hands_the_kept_carve_to_the_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let (applier, state) = cluster_applier_with_shared_at(dir.path(), "test.wal");
    let catalog = state.credentials.catalog();
    let mut waiter = state.surrogate_assigner.await_reservation_for_test(77);
    let entry = encode_entry(&MetadataEntry::SurrogateReserve {
        node_id: state.node_id,
        request_id: 77,
        batch_size: 16,
    })
    .unwrap();

    catalog.fail_next_surrogate_write_for_test();
    assert_eq!(applier.apply(&[(5, entry.clone())]).await, 0);
    assert!(
        waiter.try_recv().is_err(),
        "no batch before the carve is durable"
    );

    assert_eq!(applier.apply(&[(5, entry)]).await, 5);
    let (start, end) = waiter
        .try_recv()
        .expect("the kept carve reaches the waiter");
    assert_eq!(end - start, 16);
    assert_eq!(catalog.get_surrogate_reserve_index().unwrap(), 5);
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), end - 1);
}
