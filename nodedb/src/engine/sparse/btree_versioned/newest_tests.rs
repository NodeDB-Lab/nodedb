use nodedb_types::StorageKey;
use nodedb_types::Surrogate;

use super::super::value::{VersionedIndexEntry, VersionedPut};
use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("v.redb")).expect("open");
    (engine, dir)
}

fn key(n: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(n))
}

fn put(engine: &SparseEngine, coll: &str, row: u32, sys_from: i64) {
    engine
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: 1,
            coll,
            doc_id: &key(row),
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &[0xc0],
        })
        .expect("put");
}

fn index(engine: &SparseEngine, value: &str, row: u32, sys_from: i64, live: bool) {
    let entry = VersionedIndexEntry {
        database_id: 0,
        tenant: 1,
        coll: "c",
        field: "f",
        value,
        doc_id: &key(row),
        sys_from,
    };
    if live {
        engine.versioned_index_put(entry).expect("index put");
    } else {
        engine
            .versioned_index_tombstone(entry)
            .expect("index tombstone");
    }
}

#[test]
fn a_collection_newest_counts_tombstones_and_skips_longer_names() {
    let (engine, _dir) = open_temp();
    assert_eq!(engine.versioned_collection_newest(0, 1, "c").unwrap(), None);
    put(&engine, "c", 1, 10);
    put(&engine, "c", 2, 30);
    engine
        .versioned_tombstone(0, 1, "c", &key(1), 40)
        .expect("tombstone");
    put(&engine, "c:x", 3, 99);
    assert_eq!(
        engine.versioned_collection_newest(0, 1, "c").unwrap(),
        Some(40)
    );
    let all = engine.versioned_newest_by_collection().unwrap();
    assert_eq!(
        all.iter()
            .map(|c| (c.collection.as_str(), c.newest))
            .collect::<Vec<_>>(),
        vec![("c", 40), ("c:x", 99)]
    );
}

#[test]
fn an_index_range_answers_its_newest_entry_inclusive_of_both_bounds() {
    let (engine, _dir) = open_temp();
    index(&engine, "a", 1, 10, true);
    index(&engine, "b", 2, 20, true);
    index(&engine, "b", 2, 50, false);
    index(&engine, "c", 3, 70, true);
    index(&engine, "b:x", 4, 90, true);
    let range = |lower: Option<&'static str>, upper: Option<&'static str>| IndexNewestRange {
        database_id: 0,
        tenant: 1,
        coll: "c",
        field: "f",
        lower,
        upper,
    };
    let newest = |q| engine.versioned_index_newest_in(q).unwrap();
    assert_eq!(newest(range(Some("b"), Some("b"))), Some(50));
    assert_eq!(newest(range(Some("a"), Some("a"))), Some(10));
    assert_eq!(newest(range(Some("a"), Some("b"))), Some(50));
    assert_eq!(newest(range(Some("b"), Some("c"))), Some(90));
    assert_eq!(newest(range(None, Some("a"))), Some(10));
    assert_eq!(newest(range(Some("d"), None)), None);
    assert_eq!(newest(range(Some("x"), Some("y"))), None);
}
