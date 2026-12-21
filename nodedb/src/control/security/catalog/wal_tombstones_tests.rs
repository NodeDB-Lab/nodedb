use nodedb_types::{CollectionKey, DatabaseId};
use tempfile::TempDir;

use super::*;

fn key(database: u64, name: &str) -> CollectionKey<'_> {
    CollectionKey::from_bare(DatabaseId::new(database), name)
}

fn catalog() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("system.redb");
    let cat = SystemCatalog::open(&path).unwrap();
    (cat, tmp)
}

#[test]
fn record_and_load_roundtrip() {
    let (cat, _tmp) = catalog();
    cat.record_wal_tombstone(7, 1, "users", 100).unwrap();
    cat.record_wal_tombstone(7, 1, "orders", 150).unwrap();
    cat.record_wal_tombstone(8, 1, "users", 200).unwrap();

    let set = cat.load_wal_tombstones().unwrap();
    assert_eq!(set.len(), 3);
    assert_eq!(set.purge_lsn(key(7, "users"), 1), Some(100));
    assert_eq!(set.purge_lsn(key(7, "orders"), 1), Some(150));
    assert_eq!(set.purge_lsn(key(8, "users"), 1), Some(200));
}

#[test]
fn record_is_idempotent_and_monotone() {
    let (cat, _tmp) = catalog();
    cat.record_wal_tombstone(7, 1, "users", 100).unwrap();
    cat.record_wal_tombstone(7, 1, "users", 50).unwrap();
    assert_eq!(
        cat.load_wal_tombstones()
            .unwrap()
            .purge_lsn(key(7, "users"), 1),
        Some(100)
    );
    cat.record_wal_tombstone(7, 1, "users", 200).unwrap();
    assert_eq!(
        cat.load_wal_tombstones()
            .unwrap()
            .purge_lsn(key(7, "users"), 1),
        Some(200)
    );
}

#[test]
fn gc_removes_only_older_entries() {
    let (cat, _tmp) = catalog();
    cat.record_wal_tombstone(7, 1, "a", 10).unwrap();
    cat.record_wal_tombstone(7, 1, "b", 100).unwrap();
    cat.record_wal_tombstone(7, 1, "c", 1000).unwrap();

    let removed = cat.delete_wal_tombstones_before_lsn(500).unwrap();
    assert_eq!(removed, 2);

    let set = cat.load_wal_tombstones().unwrap();
    assert_eq!(set.len(), 1);
    assert_eq!(set.purge_lsn(key(7, "c"), 1), Some(1000));
}

#[test]
fn gc_threshold_is_strict_less_than() {
    let (cat, _tmp) = catalog();
    cat.record_wal_tombstone(7, 1, "a", 100).unwrap();
    // Threshold == purge_lsn: entry stays (not strictly less than).
    assert_eq!(cat.delete_wal_tombstones_before_lsn(100).unwrap(), 0);
    assert_eq!(cat.load_wal_tombstones().unwrap().len(), 1);
}

/// A persisted row holds the bare name. Loaded, it must shadow the
/// qualified storage name a named database's data records carry.
#[test]
fn loaded_tombstone_shadows_qualified_records() {
    let (cat, _tmp) = catalog();
    cat.record_wal_tombstone(1024, 1, "orders", 100).unwrap();
    let set = cat.load_wal_tombstones().unwrap();
    assert!(set.is_tombstoned(1024, 1, "1024/orders", 99));
    assert!(!set.is_tombstoned(1024, 1, "1024/orders", 100));
}
