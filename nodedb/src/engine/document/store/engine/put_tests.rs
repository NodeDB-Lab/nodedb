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
fn put_and_get_document() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);

    let doc = serde_json::json!({
        "name": "Alice",
        "email": "alice@example.com",
        "age": 30
    });

    doc_engine.put("users", &key(1), &doc).unwrap();
    let retrieved = doc_engine.get("users", &key(1)).unwrap().unwrap();

    assert_eq!(retrieved["name"], "Alice");
    assert_eq!(retrieved["email"], "alice@example.com");
    assert_eq!(retrieved["age"], 30);
}

#[test]
fn overwrite_document() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine
        .put("users", &key(1), &serde_json::json!({"v": 1}))
        .unwrap();
    doc_engine
        .put("users", &key(1), &serde_json::json!({"v": 2}))
        .unwrap();

    let doc = doc_engine.get("users", &key(1)).unwrap().unwrap();
    assert_eq!(doc["v"], 2);
}

#[test]
fn overwrite_moves_the_index_and_keeps_history() {
    use crate::engine::document::store::config::CollectionConfig;
    let (sparse, _dir) = make_engine();
    let mut doc_engine = DocumentEngine::new(&sparse, 0, 1);
    doc_engine.register_collection(CollectionConfig::new("users").with_index("$.city"));

    doc_engine
        .put("users", &key(1), &serde_json::json!({"city": "oslo"}))
        .unwrap();
    let first = sparse
        .versioned_latest_sys_from(0, 1, "users", &key(1))
        .unwrap()
        .unwrap();
    doc_engine
        .put("users", &key(1), &serde_json::json!({"city": "rome"}))
        .unwrap();

    assert!(
        doc_engine
            .index_lookup("users", "$.city", "s:oslo\x01", None)
            .unwrap()
            .is_empty(),
        "the overwrite tombstones the old value"
    );
    assert_eq!(
        doc_engine
            .index_lookup("users", "$.city", "s:rome\x01", None)
            .unwrap(),
        vec![key(1)]
    );
    assert_eq!(
        doc_engine
            .index_lookup("users", "$.city", "s:oslo\x01", Some(first))
            .unwrap(),
        vec![key(1)],
        "a read at the first version's cut sees the old value"
    );
    assert!(
        doc_engine
            .index_lookup("users", "$.city", "s:rome\x01", Some(first))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn raw_msgpack_roundtrip() {
    let (sparse, _dir) = make_engine();
    let doc_engine = DocumentEngine::new(&sparse, 0, 1);

    let doc = serde_json::json!({"key": "value", "num": 42});
    let rmpv_val = json_to_msgpack(&doc);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv_val).unwrap();

    doc_engine.put_raw("col", &key(1), &buf).unwrap();

    let raw = doc_engine.get_raw("col", &key(1)).unwrap().unwrap();
    assert_eq!(raw, buf);

    let decoded = doc_engine.get("col", &key(1)).unwrap().unwrap();
    assert_eq!(decoded["key"], "value");
    assert_eq!(decoded["num"], 42);
}
