use super::*;

#[test]
fn claims_roundtrip_and_delete_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    let row = CloneSourceDrain {
        clone_database: 1025,
        tenant_id: 1,
        clone_collection: "kv".into(),
        source_database: 1024,
        source_collection: "kv".into(),
    };
    catalog.put_clone_source_drain(&row).unwrap();
    catalog.put_clone_source_drain(&row).unwrap();
    assert_eq!(catalog.list_clone_source_drains().unwrap(), vec![row]);
    catalog.delete_clone_source_drain(1025, 1, "kv").unwrap();
    catalog.delete_clone_source_drain(1025, 1, "kv").unwrap();
    assert!(catalog.list_clone_source_drains().unwrap().is_empty());
}
