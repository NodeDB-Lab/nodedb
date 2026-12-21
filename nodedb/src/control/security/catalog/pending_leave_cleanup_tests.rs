use super::*;

#[test]
fn rows_survive_reopen_and_remove() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog.enqueue_pending_leave_cleanup(4, 10).unwrap();
        catalog.enqueue_pending_leave_cleanup(5, 11).unwrap();
        catalog.remove_pending_leave_cleanup(4).unwrap();
        catalog.remove_pending_leave_cleanup(9).unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.load_pending_leave_cleanups().unwrap(), vec![5]);
}
