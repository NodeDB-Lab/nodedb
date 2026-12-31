use nodedb_types::Surrogate;

use crate::engine::document::store::extract::json_to_msgpack;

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
fn secondary_index_extraction() {
    let (sparse, _dir) = make_engine();
    let mut doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine.register_collection(CollectionConfig::new("users").with_index("$.email"));

    doc_engine
        .put(
            "users",
            &key(1),
            &serde_json::json!({"name": "Alice", "email": "alice@example.com"}),
        )
        .unwrap();
    doc_engine
        .put(
            "users",
            &key(2),
            &serde_json::json!({"name": "Bob", "email": "bob@example.com"}),
        )
        .unwrap();

    let results = doc_engine
        .index_lookup("users", "$.email", "s:alice@example.com\x01", None)
        .unwrap();
    assert_eq!(results, vec![key(1)]);
}

#[test]
fn array_index_extraction() {
    let (sparse, _dir) = make_engine();
    let mut doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine.register_collection(CollectionConfig::new("users").with_index("$.tags[]"));

    doc_engine
        .put(
            "users",
            &key(1),
            &serde_json::json!({"name": "Alice", "tags": ["admin", "editor"]}),
        )
        .unwrap();

    let results = doc_engine
        .index_lookup("users", "$.tags", "s:admin\x01", None)
        .unwrap();
    assert_eq!(results, vec![key(1)]);

    let results = doc_engine
        .index_lookup("users", "$.tags", "s:editor\x01", None)
        .unwrap();
    assert_eq!(results, vec![key(1)]);
}

#[test]
fn nested_field_index() {
    let (sparse, _dir) = make_engine();
    let mut doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine.register_collection(CollectionConfig::new("docs").with_index("$.metadata.lang"));

    doc_engine
        .put(
            "docs",
            &key(1),
            &serde_json::json!({"title": "Hello", "metadata": {"lang": "en"}}),
        )
        .unwrap();

    let results = doc_engine
        .index_lookup("docs", "$.metadata.lang", "s:en\x01", None)
        .unwrap();
    assert_eq!(results, vec![key(1)]);
}

#[test]
fn put_raw_with_index_extraction() {
    let (sparse, _dir) = make_engine();
    let mut doc_engine = DocumentEngine::new(&sparse, 0, 1);

    doc_engine.register_collection(CollectionConfig::new("items").with_index("$.category"));

    let doc = serde_json::json!({"name": "Widget", "category": "tools"});
    let rmpv_val = json_to_msgpack(&doc);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv_val).unwrap();

    doc_engine.put_raw("items", &key(1), &buf).unwrap();

    let results = doc_engine
        .index_lookup("items", "$.category", "s:tools\x01", None)
        .unwrap();
    assert_eq!(results, vec![key(1)]);
}
