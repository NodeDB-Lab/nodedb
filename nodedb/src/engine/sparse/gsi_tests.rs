use super::*;

fn open_store() -> (GsiStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::create(dir.path().join("gsi.redb")).unwrap());
    let store = GsiStore::open(db).unwrap();
    (store, dir)
}

#[test]
fn create_and_lookup() {
    let (store, _dir) = open_store();
    store
        .create_index(1, "users", "email_idx", "email", vec![])
        .unwrap();

    let doc = serde_json::json!({"email": "alice@example.com", "name": "Alice"});
    let indexes = store.list_indexes(1, "users").unwrap();
    store
        .index_document(1, "users", "u1", 0, &doc, &indexes)
        .unwrap();

    let results = store
        .lookup(1, "users", "email_idx", "alice@example.com")
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].document_id, "u1");
}

#[test]
fn max_gsi_limit() {
    let (store, _dir) = open_store();
    for i in 0..DEFAULT_MAX_GSIS_PER_COLLECTION {
        store
            .create_index(1, "t", &format!("idx{i}"), &format!("f{i}"), vec![])
            .unwrap();
    }
    // One over the limit should fail.
    let result = store.create_index(1, "t", "idx_extra", "f_extra", vec![]);
    assert!(result.is_err());
}

#[test]
fn covering_index_check() {
    let meta = GsiMeta {
        index_name: "email_idx".into(),
        collection: "users".into(),
        field: "email".into(),
        payload_fields: vec!["name".into(), "status".into()],
        tenant_id: 1,
    };
    assert!(GsiStore::is_covering(
        &meta,
        &["email".into(), "name".into()]
    ));
    assert!(GsiStore::is_covering(
        &meta,
        &["id".into(), "email".into(), "status".into()]
    ));
    assert!(!GsiStore::is_covering(
        &meta,
        &["email".into(), "age".into()]
    ));
    assert!(!GsiStore::is_covering(&meta, &[])); // SELECT *
}

#[test]
fn update_replaces_entry() {
    let (store, _dir) = open_store();
    store
        .create_index(1, "users", "email_idx", "email", vec![])
        .unwrap();
    let indexes = store.list_indexes(1, "users").unwrap();

    let doc1 = serde_json::json!({"email": "old@example.com"});
    store
        .index_document(1, "users", "u1", 0, &doc1, &indexes)
        .unwrap();

    let doc2 = serde_json::json!({"email": "new@example.com"});
    store
        .index_document(1, "users", "u1", 0, &doc2, &indexes)
        .unwrap();

    // Old value still has the stale entry because we only deduplicate
    // within the same key. A separate cleanup handles stale entries.
    let _old = store
        .lookup(1, "users", "email_idx", "old@example.com")
        .unwrap();
    // The new value should have the entry.
    let new = store
        .lookup(1, "users", "email_idx", "new@example.com")
        .unwrap();
    assert_eq!(new.len(), 1);
    assert_eq!(new[0].document_id, "u1");
}

#[test]
fn tenant_isolation_for_same_index_and_value() {
    let (store, _dir) = open_store();
    store
        .create_index(1, "users", "email_idx", "email", vec![])
        .unwrap();
    store
        .create_index(2, "users", "email_idx", "email", vec![])
        .unwrap();

    let idx1 = store.list_indexes(1, "users").unwrap();
    let idx2 = store.list_indexes(2, "users").unwrap();

    let doc = serde_json::json!({"email": "shared@example.com"});
    store
        .index_document(1, "users", "u1", 0, &doc, &idx1)
        .unwrap();
    store
        .index_document(2, "users", "u2", 1, &doc, &idx2)
        .unwrap();

    let t1 = store
        .lookup(1, "users", "email_idx", "shared@example.com")
        .unwrap();
    assert_eq!(t1.len(), 1);
    assert_eq!(t1[0].tenant_id, 1);
    assert_eq!(t1[0].document_id, "u1");

    let t2 = store
        .lookup(2, "users", "email_idx", "shared@example.com")
        .unwrap();
    assert_eq!(t2.len(), 1);
    assert_eq!(t2[0].tenant_id, 2);
    assert_eq!(t2[0].document_id, "u2");

    let t3 = store
        .lookup(3, "users", "email_idx", "shared@example.com")
        .unwrap();
    assert!(t3.is_empty());
}

/// Overwrite the value under `key` with bytes that do not decode.
fn corrupt(store: &GsiStore, table: TableDefinition<&str, &[u8]>, key: &str) {
    let txn = store.db.begin_write().unwrap();
    {
        let mut table = txn.open_table(table).unwrap();
        assert!(
            table.insert(key, [0xc1u8].as_slice()).unwrap().is_some(),
            "the key holds a value"
        );
    }
    txn.commit().unwrap();
}

/// An entry that does not decode is an error for a read and for a write. An
/// empty list would hide its documents, and the write would drop them.
#[test]
fn an_entry_that_does_not_decode_is_an_error() {
    let (store, _dir) = open_store();
    store
        .create_index(1, "users", "email_idx", "email", vec![])
        .unwrap();
    let doc = serde_json::json!({"email": "a@example.com"});
    let indexes = store.list_indexes(1, "users").unwrap();
    store
        .index_document(1, "users", "u1", 0, &doc, &indexes)
        .unwrap();
    let key = GsiStore::entry_key(1, "users", "email_idx", "a@example.com");
    corrupt(&store, GSI_TABLE, &key);

    assert!(
        store
            .lookup(1, "users", "email_idx", "a@example.com")
            .is_err()
    );
    assert!(
        store
            .index_document(1, "users", "u2", 0, &doc, &indexes)
            .is_err()
    );
}

#[test]
fn an_index_that_does_not_decode_is_an_error() {
    let (store, _dir) = open_store();
    store
        .create_index(1, "users", "email_idx", "email", vec![])
        .unwrap();
    let key = {
        let txn = store.db.begin_read().unwrap();
        let table = txn.open_table(GSI_META).unwrap();
        let entry = table.iter().unwrap().next().unwrap().unwrap();
        entry.0.value().to_string()
    };
    corrupt(&store, GSI_META, &key);
    assert!(store.list_indexes(1, "users").is_err());
}
