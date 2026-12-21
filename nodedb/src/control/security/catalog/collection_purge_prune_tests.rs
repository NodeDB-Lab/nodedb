use super::super::collection_purge_log::tests::{DAY_MS, names, purge};
use super::*;

#[test]
fn a_prune_removes_old_rows_and_raises_the_floor() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    for row in [
        purge(1, 7, 10, "a", DAY_MS),
        purge(1, 7, 20, "b", 2 * DAY_MS),
        purge(1, 7, 30, "c", 5 * DAY_MS),
        purge(1, 8, 5, "other", 4 * DAY_MS),
    ] {
        catalog.record_collection_purge(&row).unwrap();
    }
    assert_eq!(catalog.oldest_collection_purge_ms().unwrap(), Some(DAY_MS));

    assert_eq!(catalog.prune_collection_purge_log(3 * DAY_MS).unwrap(), 2);
    let tail = catalog.collection_purges_after(1, 7, 0).unwrap();
    assert_eq!(names(&tail), vec![(30, "c")]);
    assert_eq!(tail.retention_floor, 20);
    let other = catalog.collection_purges_after(1, 8, 0).unwrap();
    assert_eq!(names(&other), vec![(5, "other")]);
    assert_eq!(other.retention_floor, 0);

    // A repeat prunes nothing, and a lower cutoff moves no floor down.
    assert_eq!(catalog.prune_collection_purge_log(3 * DAY_MS).unwrap(), 0);
    assert_eq!(catalog.prune_collection_purge_log(0).unwrap(), 0);
    assert_eq!(
        catalog
            .collection_purges_after(1, 7, 0)
            .unwrap()
            .retention_floor,
        20
    );
}

#[test]
fn a_pruned_row_is_not_written_again_on_replay() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    catalog
        .record_collection_purge(&purge(1, 7, 10, "a", DAY_MS))
        .unwrap();
    catalog
        .record_collection_purge(&purge(1, 7, 20, "b", 5 * DAY_MS))
        .unwrap();
    catalog.prune_collection_purge_log(2 * DAY_MS).unwrap();
    assert!(
        !catalog
            .record_collection_purge(&purge(1, 7, 10, "a", DAY_MS))
            .unwrap()
    );
    let tail = catalog.collection_purges_after(1, 7, 0).unwrap();
    assert_eq!(names(&tail), vec![(20, "b")]);
    assert_eq!(tail.retention_floor, 10);
}
