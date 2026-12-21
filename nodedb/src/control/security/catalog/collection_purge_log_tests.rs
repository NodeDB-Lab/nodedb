use super::*;

pub(crate) const DAY_MS: u64 = 86_400_000;

pub(crate) fn purge(db: u64, tenant: u64, index: u64, name: &str, at_ms: u64) -> CollectionPurge {
    CollectionPurge {
        database_id: db,
        tenant_id: tenant,
        purge_index: index,
        name: name.to_string(),
        record: StoredPurgeRecord {
            incarnation: Hlc::new(index, 0),
            purged_at_ms: at_ms,
        },
    }
}

pub(crate) fn names(tail: &PurgeLogTail) -> Vec<(u64, &str)> {
    tail.purges
        .iter()
        .map(|p| (p.purge_index, p.name.as_str()))
        .collect()
}

#[test]
fn rows_read_back_past_a_position_in_their_scope_only() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    for row in [
        purge(1, 7, 10, "orders", DAY_MS),
        purge(1, 7, 20, "users", DAY_MS),
        purge(1, 8, 15, "orders", DAY_MS),
        purge(2, 7, 12, "orders", DAY_MS),
    ] {
        assert!(catalog.record_collection_purge(&row).unwrap());
    }
    let tail = catalog.collection_purges_after(1, 7, 0).unwrap();
    assert_eq!(names(&tail), vec![(10, "orders"), (20, "users")]);
    assert_eq!(tail.retention_floor, 0);
    let tail = catalog.collection_purges_after(1, 7, 10).unwrap();
    assert_eq!(names(&tail), vec![(20, "users")]);
    assert!(
        catalog
            .collection_purges_after(1, 7, u64::MAX)
            .unwrap()
            .purges
            .is_empty()
    );
    let tail = catalog.collection_purges_after(1, 8, 0).unwrap();
    assert_eq!(names(&tail), vec![(15, "orders")]);
}

#[test]
fn a_rewrite_keeps_the_first_row() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let first = purge(1, 7, 10, "orders", DAY_MS);
    catalog.record_collection_purge(&first).unwrap();
    let mut again = first.clone();
    again.record.incarnation = Hlc::ZERO;
    assert!(catalog.record_collection_purge(&again).unwrap());
    let tail = catalog.collection_purges_after(1, 7, 0).unwrap();
    assert_eq!(tail.purges, vec![first]);
}

#[test]
fn the_latest_row_of_a_name_is_found() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    catalog
        .record_collection_purge(&purge(1, 7, 10, "a", DAY_MS))
        .unwrap();
    catalog
        .record_collection_purge(&purge(1, 7, 40, "a", DAY_MS))
        .unwrap();
    let latest = catalog.latest_collection_purge(1, 7, "a").unwrap();
    assert_eq!(latest.map(|p| p.purge_index), Some(40));
    assert!(
        catalog
            .latest_collection_purge(1, 7, "b")
            .unwrap()
            .is_none()
    );
}

#[test]
fn dropping_a_database_removes_its_rows() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    catalog
        .record_collection_purge(&purge(1, 7, 10, "a", DAY_MS))
        .unwrap();
    catalog
        .record_collection_purge(&purge(2, 7, 11, "a", DAY_MS))
        .unwrap();
    catalog.delete_collection_purge_log(1).unwrap();
    assert!(
        catalog
            .collection_purges_after(1, 7, 0)
            .unwrap()
            .purges
            .is_empty()
    );
    assert_eq!(
        catalog
            .collection_purges_after(2, 7, 0)
            .unwrap()
            .purges
            .len(),
        1
    );
}
