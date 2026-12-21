use super::*;

fn row(vshard_id: u32, epoch: u64, position: u32, log: &[u8]) -> StoredBarrierLog {
    StoredBarrierLog {
        vshard_id,
        epoch,
        position,
        log: log.to_vec(),
    }
}

fn put(catalog: &SystemCatalog, row: &StoredBarrierLog) {
    let bytes = row.log.clone();
    catalog
        .fold_calvin_barrier_log(row.vshard_id, row.epoch, row.position, |_| Ok(Some(bytes)))
        .expect("fold");
}

/// A fold sees the row it replaces, and the row reloads.
#[test]
fn a_fold_sees_the_held_row() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    put(&catalog, &row(3, 7, 1, b"a"));
    catalog
        .fold_calvin_barrier_log(3, 7, 1, |held| {
            assert_eq!(held, Some(b"a".as_slice()));
            Ok(Some(b"ab".to_vec()))
        })
        .expect("fold");
    assert_eq!(
        catalog.load_calvin_barrier_log(3, 7, 1).expect("load"),
        Some(b"ab".to_vec())
    );
    assert_eq!(
        catalog.load_calvin_barrier_log(3, 7, 2).expect("load"),
        None
    );
    // A fold that keeps the row commits nothing.
    catalog
        .fold_calvin_barrier_log(3, 7, 1, |_| Ok(None))
        .expect("fold");
    catalog
        .fold_calvin_barrier_log(3, 7, 2, |_| Ok(None))
        .expect("fold");
    assert_eq!(
        catalog.load_calvin_barrier_log(3, 7, 1).expect("load"),
        Some(b"ab".to_vec())
    );
    assert_eq!(
        catalog.load_calvin_barrier_log(3, 7, 2).expect("load"),
        None
    );
}

/// A load of some vShards returns their rows alone, in key order.
#[test]
fn rows_load_per_vshard_in_key_order() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    put(&catalog, &row(4, 2, 0, b"y"));
    put(&catalog, &row(3, 9, 0, b"x"));
    put(&catalog, &row(3, 1, 5, b"w"));
    let all = catalog.load_calvin_barrier_logs(None).expect("load");
    assert_eq!(
        all,
        vec![row(3, 1, 5, b"w"), row(3, 9, 0, b"x"), row(4, 2, 0, b"y")]
    );
    let only = catalog
        .load_calvin_barrier_logs(Some(&BTreeSet::from([4])))
        .expect("load");
    assert_eq!(only, vec![row(4, 2, 0, b"y")]);
}

/// The rows a crash at this instant leaves: the file as it stands,
/// opened from a copy while the live catalog keeps its own open.
fn rows_after_crash(path: &std::path::Path, copy: &std::path::Path) -> Vec<(u32, u64, u32)> {
    std::fs::copy(path, copy).expect("copy the catalog file");
    let db = redb::Database::create(copy).expect("open the copy");
    let txn = db.begin_read().expect("read txn");
    let Ok(table) = txn.open_table(CALVIN_BARRIER_LOGS) else {
        return Vec::new();
    };
    table
        .iter()
        .expect("iter")
        .map(|row| row.expect("row").0.value())
        .collect()
}

/// A fold is visible at once, and a crash rolls it back. The persist
/// after it makes every fold durable, and a second persist commits
/// nothing.
#[test]
fn a_fold_persists_only_with_the_persist() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("catalog");
    put(&catalog, &row(3, 7, 1, b"a"));
    put(&catalog, &row(4, 2, 0, b"b"));
    assert_eq!(
        catalog.load_calvin_barrier_log(3, 7, 1).expect("load"),
        Some(b"a".to_vec()),
        "a fold is visible to reads"
    );
    assert!(
        rows_after_crash(&path, &dir.path().join("crash-1.redb")).is_empty(),
        "a crash rolls the folds back"
    );

    catalog.persist_calvin_barrier_logs().expect("persist");
    assert_eq!(
        rows_after_crash(&path, &dir.path().join("crash-2.redb")),
        vec![(3, 7, 1), (4, 2, 0)]
    );
    assert!(
        !catalog.calvin_barrier_logs_pending.load(Ordering::Acquire),
        "nothing waits to persist"
    );
    catalog.persist_calvin_barrier_logs().expect("persist");
}

/// A failed persist keeps the folds pending, and the next persist
/// makes them durable.
#[test]
fn a_failed_persist_keeps_the_folds_pending() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("catalog");
    put(&catalog, &row(3, 7, 1, b"a"));
    catalog.fail_next_calvin_barrier_persist_for_test();
    assert!(catalog.persist_calvin_barrier_logs().is_err());
    assert!(rows_after_crash(&path, &dir.path().join("crash-1.redb")).is_empty());
    catalog.persist_calvin_barrier_logs().expect("persist");
    assert_eq!(
        rows_after_crash(&path, &dir.path().join("crash-2.redb")),
        vec![(3, 7, 1)]
    );
}

/// A replace drops every row of the named vShards and keeps the rest.
#[test]
fn a_replace_swaps_the_named_vshards_rows() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    put(&catalog, &row(3, 1, 0, b"old"));
    put(&catalog, &row(4, 1, 0, b"kept"));
    catalog
        .replace_calvin_barrier_logs(&BTreeSet::from([3]), &[row(3, 2, 0, b"new")])
        .expect("replace");
    let all = catalog.load_calvin_barrier_logs(None).expect("load");
    assert_eq!(all, vec![row(3, 2, 0, b"new"), row(4, 1, 0, b"kept")]);
    catalog
        .remove_calvin_barrier_logs(&[(3, 2, 0), (9, 9, 9)])
        .expect("remove");
    let all = catalog.load_calvin_barrier_logs(None).expect("load");
    assert_eq!(all, vec![row(4, 1, 0, b"kept")]);
}
