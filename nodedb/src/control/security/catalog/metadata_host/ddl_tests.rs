use super::*;

#[test]
fn pending_ddl_survives_reopen_and_remove() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let record = |token| StoredPendingDdl {
        token,
        objects: Vec::new(),
        proposed_at: Hlc::new(5, 1),
    };
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog.put_pending_ddl(&record(7)).unwrap();
        catalog.put_pending_ddl(&record(9)).unwrap();
        catalog.remove_pending_ddl(9).unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.load_pending_ddl().unwrap(), vec![record(7)]);
}
