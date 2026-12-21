use super::*;

#[test]
fn open_creates_tables_in_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    let _ = EdgeStore::open(&path).unwrap();
    assert!(path.exists());
}

#[test]
fn open_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    let _a = EdgeStore::open(&path).unwrap();
    drop(_a);
    let _b = EdgeStore::open(&path).unwrap();
}

#[test]
fn opens_and_migrates_legacy_v1_node_surrogates_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.redb");
    {
        let db = redb::Database::create(&path).unwrap();
        let write_txn = db.begin_write().unwrap();
        {
            let mut edges = write_txn.open_table(EDGES).unwrap();
            let key =
                super::super::temporal::versioned_edge_key("people", "alice", "knows", "bob", 1)
                    .unwrap();
            edges
                .insert((0u64, 1u64, key.as_str()), [0x95u8, 0].as_slice())
                .unwrap();

            let mut v1 = write_txn.open_table(LEGACY_NODE_SURROGATES_V1).unwrap();
            v1.insert((0u64, 1u64, "alice"), 10u32).unwrap();
            v1.insert((0u64, 1u64, "bob"), 20u32).unwrap();
            v1.insert((0u64, 1u64, "zero"), 0u32).unwrap();
        }
        write_txn.commit().unwrap();
    }

    let store = EdgeStore::open(&path).expect("v1 store opens without TableTypeMismatch");
    let mut migrated = store.scan_all_node_surrogates().unwrap();
    migrated.sort();
    assert_eq!(
        migrated,
        vec![
            (
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "people".to_string(),
                "alice".to_string(),
                10
            ),
            (
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "people".to_string(),
                "bob".to_string(),
                20
            ),
        ]
    );
    assert_eq!(
        store
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "people", "alice")
            .unwrap(),
        Some(10)
    );
    assert!(matches!(
        store
            .db()
            .begin_read()
            .unwrap()
            .open_table(LEGACY_NODE_SURROGATES_V1),
        Err(redb::TableError::TableDoesNotExist(_))
    ));
    drop(store);

    let reopened = EdgeStore::open(&path).expect("reopening migrated store is idempotent");
    assert_eq!(
        reopened
            .node_surrogate(DatabaseId::DEFAULT, TenantId::new(1), "people", "bob")
            .unwrap(),
        Some(20)
    );
}
