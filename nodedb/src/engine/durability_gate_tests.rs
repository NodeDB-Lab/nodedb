use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::*;

const T: TableDefinition<u64, u64> = TableDefinition::new("t");

fn put(db: &GatedDatabase, key: u64) {
    let txn = db.begin_write().unwrap();
    txn.open_table(T).unwrap().insert(key, key).unwrap();
    txn.commit().unwrap();
}

/// The keys a crash at this instant leaves: the file as it stands, opened
/// from a copy while the live database keeps its own open.
fn keys_after_crash(path: &std::path::Path, copy: &std::path::Path) -> Vec<u64> {
    std::fs::copy(path, copy).unwrap();
    let db = Database::create(copy).unwrap();
    let txn = db.begin_read().unwrap();
    let Ok(table) = txn.open_table(T) else {
        return Vec::new();
    };
    table
        .iter()
        .unwrap()
        .map(|entry| entry.unwrap().0.value())
        .collect()
}

/// A deferred commit is visible at once, and a crash rolls it back. The
/// durable commit after it persists both.
#[test]
fn a_deferred_commit_persists_only_with_a_durable_one() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gated.redb");
    let db = GatedDatabase::create(&path).unwrap();
    put(&db, 1);
    db.defer();
    put(&db, 2);
    {
        let read = db.begin_read().unwrap();
        assert_eq!(
            read.open_table(T)
                .unwrap()
                .get(2)
                .unwrap()
                .map(|v| v.value()),
            Some(2),
            "a deferred commit is visible to reads"
        );
    }
    assert_eq!(
        keys_after_crash(&path, &dir.path().join("crash-1.redb")),
        [1],
        "a crash rolls a deferred commit back"
    );

    db.persist().unwrap();
    db.resume();
    db.resolve_journal();
    assert!(!db.is_deferred());
    assert_eq!(
        keys_after_crash(&path, &dir.path().join("crash-2.redb")),
        [1, 2]
    );
}

/// A durable commit persists the deferred commits before it, so the
/// database holds nothing unpersisted after it.
#[test]
fn a_durable_commit_clears_pending() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gated.redb");
    let db = GatedDatabase::create(&path).unwrap();
    assert!(!db.has_unpersisted());
    db.defer();
    put(&db, 1);
    assert!(db.has_unpersisted());

    let txn = db.begin_durable_write().unwrap();
    txn.open_table(T).unwrap().insert(2, 2).unwrap();
    txn.commit().unwrap();
    assert!(!db.has_unpersisted());
    assert_eq!(
        keys_after_crash(&path, &dir.path().join("crash.redb")),
        [1, 2]
    );

    put(&db, 3);
    assert!(db.has_unpersisted(), "a later deferred commit is pending");
    db.resume();
    db.resolve_journal();
}
