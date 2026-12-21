use nodedb_types::Surrogate;

use super::*;
use crate::engine::sparse::btree_versioned::VersionedIndexEntry;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    (engine, dir)
}

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

#[test]
fn for_each_matches_scan_documents() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine.put(0, 1, "users", &key(2), b"bob", 11).unwrap();
    engine.put(0, 1, "users", &key(3), b"carol", 12).unwrap();

    let materialized = engine.scan_documents(0, 1, "users", usize::MAX).unwrap();

    let mut streamed: Vec<(StorageKey, Vec<u8>)> = Vec::new();
    engine
        .scan_documents_for_each(0, 1, "users", usize::MAX, |doc_id, bytes| {
            streamed.push((*doc_id, bytes.to_vec()));
            Ok(())
        })
        .unwrap();

    assert_eq!(materialized.len(), 3);
    assert_eq!(materialized, streamed);
}

#[test]
fn scan_yields_the_current_version_once_per_row() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"a1", 10).unwrap();
    engine.put(0, 1, "users", &key(1), b"a2", 20).unwrap();
    engine.put(0, 1, "users", &key(2), b"b1", 15).unwrap();
    engine.delete(0, 1, "users", &key(2), 25).unwrap();
    engine.put(0, 1, "users", &key(3), b"c1", 30).unwrap();
    let rows = engine.scan_documents(0, 1, "users", usize::MAX).unwrap();
    assert_eq!(
        rows,
        vec![(key(1), b"a2".to_vec()), (key(3), b"c1".to_vec())]
    );
}

#[test]
fn for_each_respects_limit() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine.put(0, 1, "users", &key(2), b"bob", 11).unwrap();
    engine.put(0, 1, "users", &key(3), b"carol", 12).unwrap();

    let materialized = engine.scan_documents(0, 1, "users", 2).unwrap();

    let mut streamed: Vec<(StorageKey, Vec<u8>)> = Vec::new();
    engine
        .scan_documents_for_each(0, 1, "users", 2, |doc_id, bytes| {
            streamed.push((*doc_id, bytes.to_vec()));
            Ok(())
        })
        .unwrap();

    assert_eq!(materialized.len(), 2);
    assert_eq!(materialized, streamed);
}

#[test]
fn for_each_propagates_callback_error() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine.put(0, 1, "users", &key(2), b"bob", 11).unwrap();

    let mut seen = 0usize;
    let result = engine.scan_documents_for_each(0, 1, "users", usize::MAX, |_doc_id, _bytes| {
        seen += 1;
        Err(crate::Error::Internal {
            detail: "stop".to_string(),
        })
    });

    assert!(result.is_err());
    assert_eq!(seen, 1);
}

#[test]
fn index_groups_count_current_entries_only() {
    let (engine, _dir) = open_temp();
    let put = |value: &str, id: u32, sys_from: i64| {
        engine
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 1,
                coll: "users",
                field: "city",
                value,
                doc_id: &key(id),
                sys_from,
            })
            .unwrap();
    };
    put("oslo", 1, 10);
    put("oslo", 2, 10);
    put("rome", 3, 10);
    engine
        .versioned_index_tombstone(VersionedIndexEntry {
            database_id: 0,
            tenant: 1,
            coll: "users",
            field: "city",
            value: "oslo",
            doc_id: &key(2),
            sys_from: 20,
        })
        .unwrap();
    put("rome", 2, 20);
    let groups: Vec<(String, usize)> = engine
        .scan_index_groups(0, 1, "users", "city")
        .unwrap()
        .into_iter()
        .map(|group| (group.value, group.count))
        .collect();
    assert_eq!(
        groups,
        vec![("oslo".to_string(), 1), ("rome".to_string(), 2)]
    );
}
