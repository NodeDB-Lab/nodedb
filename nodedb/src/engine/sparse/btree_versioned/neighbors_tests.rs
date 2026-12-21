use super::*;
use crate::engine::sparse::btree_versioned::VersionedPut;

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "c";

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let e = SparseEngine::open(&dir.path().join("t.redb")).unwrap();
    (e, dir)
}

fn key() -> StorageKey {
    StorageKey::for_surrogate(nodedb_types::Surrogate::new(9))
}

fn put(e: &SparseEngine, sys_from: i64, body: &[u8]) {
    e.versioned_put(VersionedPut {
        database_id: DB,
        tenant: TID,
        coll: COLL,
        doc_id: &key(),
        sys_from,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        body,
    })
    .unwrap();
}

fn neighbors(e: &SparseEngine, sys_from: i64) -> VersionNeighbors {
    let txn = e.begin_write().unwrap();
    e.versioned_neighbors_in_txn(&txn, DB, TID, COLL, &key(), sys_from)
        .unwrap()
}

#[test]
fn neighbors_skip_the_version_at_the_ordinal() {
    let (e, _d) = open_temp();
    put(&e, 10, b"a");
    put(&e, 20, b"b");
    e.versioned_tombstone(DB, TID, COLL, &key(), 30).unwrap();

    let mid = neighbors(&e, 20);
    assert_eq!(
        mid.predecessor,
        Some(AdjacentVersion {
            sys_from: 10,
            body: Some(b"a".to_vec())
        })
    );
    assert_eq!(
        mid.successor,
        Some(AdjacentVersion {
            sys_from: 30,
            body: None
        })
    );

    let between = neighbors(&e, 15);
    assert_eq!(between.predecessor.map(|v| v.sys_from), Some(10));
    assert_eq!(between.successor.map(|v| v.sys_from), Some(20));
}

#[test]
fn neighbors_at_the_ends_are_absent() {
    let (e, _d) = open_temp();
    put(&e, 10, b"a");
    assert_eq!(neighbors(&e, 5).predecessor, None);
    assert_eq!(neighbors(&e, 10).successor, None);
    assert_eq!(neighbors(&e, 11).successor, None);
}
