use super::*;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

/// A backup refuses a clone that still delegates to its source, and takes
/// the same collection once it is materialized.
#[test]
fn backup_refuses_an_unmaterialized_clone() {
    let (_dir, catalog) = open_catalog();
    let mut coll = StoredCollection::stamped_for_test(1, "orders", "admin");
    coll.cloned_from = Some(nodedb_types::CloneOrigin {
        source_database: DatabaseId::new(1024),
        source_collection: "orders".into(),
        as_of_lsn: nodedb_types::Lsn::new(10),
        clone_created_at: nodedb_types::Lsn::new(11),
        kv_surrogate_ceiling: None,
    });
    catalog.put_collection(DatabaseId::DEFAULT, &coll).unwrap();

    let err = tenant_databases_in(&catalog, 1)
        .err()
        .expect("an unmaterialized clone fails the backup");
    assert!(matches!(err, Error::BadRequest { .. }), "{err}");

    coll.cloned_from = None;
    coll.clone_status = nodedb_types::CloneStatus::Materialized;
    catalog.put_collection(DatabaseId::DEFAULT, &coll).unwrap();
    assert_eq!(tenant_databases_in(&catalog, 1).unwrap().len(), 1);
}
