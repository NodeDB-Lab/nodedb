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
fn delete_document() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);

    let doc = serde_json::json!({"name": "Bob"});
    doc_engine.put("users", &key(1), &doc).unwrap();
    assert!(doc_engine.delete("users", &key(1)).unwrap());
    assert!(doc_engine.get("users", &key(1)).unwrap().is_none());
    assert!(!doc_engine.delete("users", &key(1)).unwrap());
    let tombstone = sparse
        .versioned_latest_sys_from(0, 1, "users", &key(1))
        .unwrap()
        .unwrap();
    assert!(
        sparse
            .versioned_get_as_of(0, 1, "users", &key(1), Some(tombstone - 1), None)
            .unwrap()
            .is_some(),
        "the deleted row stays visible below its tombstone"
    );
}
