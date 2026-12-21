use nodedb_types::Surrogate;

use crate::engine::sparse::btree::SparseEngine;

use super::*;

fn make_engine() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("doc.redb")).unwrap();
    (engine, dir)
}

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

#[test]
fn get_nonexistent_returns_none() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);
    assert!(doc_engine.get("users", &key(1)).unwrap().is_none());
}

#[test]
fn collections_are_isolated() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine
        .put("users", &key(1), &serde_json::json!({"type": "user"}))
        .unwrap();
    doc_engine
        .put("orders", &key(1), &serde_json::json!({"type": "order"}))
        .unwrap();

    let user = doc_engine.get("users", &key(1)).unwrap().unwrap();
    let order = doc_engine.get("orders", &key(1)).unwrap().unwrap();
    assert_eq!(user["type"], "user");
    assert_eq!(order["type"], "order");
}
