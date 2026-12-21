use nodedb_types::Surrogate;

use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    (engine, dir)
}

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

#[test]
fn put_and_get() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine.put(0, 1, "users", &key(2), b"bob", 11).unwrap();
    assert_eq!(
        engine.get(0, 1, "users", &key(1)).unwrap(),
        Some(b"alice".to_vec())
    );
    assert_eq!(
        engine.get(0, 1, "users", &key(2)).unwrap(),
        Some(b"bob".to_vec())
    );
    assert_eq!(engine.get(0, 1, "users", &key(3)).unwrap(), None);
}

#[test]
fn databases_are_isolated() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine
        .put(7, 1, "users", &key(1), b"alice-db7", 11)
        .unwrap();
    assert_eq!(
        engine.get(0, 1, "users", &key(1)).unwrap(),
        Some(b"alice".to_vec())
    );
    assert_eq!(
        engine.get(7, 1, "users", &key(1)).unwrap(),
        Some(b"alice-db7".to_vec())
    );
}

#[test]
fn put_overwrites_current_and_keeps_history() {
    let (engine, _dir) = open_temp();
    assert_eq!(
        engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap(),
        None
    );
    assert_eq!(
        engine.put(0, 1, "users", &key(1), b"ALICE", 20).unwrap(),
        Some(b"alice".to_vec())
    );
    assert_eq!(
        engine.get(0, 1, "users", &key(1)).unwrap(),
        Some(b"ALICE".to_vec())
    );
    assert_eq!(
        engine
            .versioned_get_as_of(0, 1, "users", &key(1), Some(15), None)
            .unwrap(),
        Some(b"alice".to_vec()),
        "the superseded version stays visible at a cut below its successor"
    );
}

#[test]
fn delete_tombstones_and_reinsert_reads_back() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    assert_eq!(
        engine.delete(0, 1, "users", &key(1), 20).unwrap(),
        Some(b"alice".to_vec())
    );
    assert_eq!(engine.get(0, 1, "users", &key(1)).unwrap(), None);
    assert_eq!(
        engine.delete(0, 1, "users", &key(1), 30).unwrap(),
        None,
        "a delete of a deleted row writes nothing"
    );
    assert_eq!(
        engine
            .versioned_latest_sys_from(0, 1, "users", &key(1))
            .unwrap(),
        Some(20)
    );
    engine.put(0, 1, "users", &key(1), b"again", 40).unwrap();
    let at = |cut: i64| {
        engine
            .versioned_get_as_of(0, 1, "users", &key(1), Some(cut), None)
            .unwrap()
    };
    assert_eq!(at(5), None);
    assert_eq!(at(10), Some(b"alice".to_vec()));
    assert_eq!(at(25), None);
    assert_eq!(at(40), Some(b"again".to_vec()));
    assert_eq!(
        engine.get(0, 1, "users", &key(1)).unwrap(),
        Some(b"again".to_vec())
    );
}

#[test]
fn collections_are_isolated() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    engine.put(0, 1, "orders", &key(1), b"order-1", 11).unwrap();
    assert_eq!(
        engine.get(0, 1, "users", &key(1)).unwrap(),
        Some(b"alice".to_vec())
    );
    assert_eq!(
        engine.get(0, 1, "orders", &key(1)).unwrap(),
        Some(b"order-1".to_vec())
    );
}

#[test]
fn approx_bytes_counts_history() {
    let (engine, _dir) = open_temp();
    engine.put(0, 1, "users", &key(1), b"alice", 10).unwrap();
    let one = engine.approx_bytes_for_collection(0, 1, "users").unwrap();
    engine.put(0, 1, "users", &key(1), b"alice", 20).unwrap();
    let two = engine.approx_bytes_for_collection(0, 1, "users").unwrap();
    assert_eq!(two, one * 2, "a superseded version keeps its bytes");
}

#[test]
fn history_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse.redb");
    {
        let engine = SparseEngine::open(&path).unwrap();
        engine.put(0, 1, "users", &key(1), b"v1", 10).unwrap();
        engine.put(0, 1, "users", &key(1), b"v2", 20).unwrap();
        engine.delete(0, 1, "users", &key(1), 30).unwrap();
    }
    let engine = SparseEngine::open(&path).unwrap();
    let at = |cut: i64| {
        engine
            .versioned_get_as_of(0, 1, "users", &key(1), Some(cut), None)
            .unwrap()
    };
    assert_eq!(at(15), Some(b"v1".to_vec()));
    assert_eq!(at(25), Some(b"v2".to_vec()));
    assert_eq!(at(35), None);
    assert_eq!(engine.get(0, 1, "users", &key(1)).unwrap(), None);
}
