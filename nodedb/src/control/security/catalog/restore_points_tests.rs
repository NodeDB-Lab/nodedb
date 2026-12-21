use super::*;

#[test]
fn points_list_in_id_order_and_rewrites_are_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    assert!(catalog.list_restore_points().unwrap().is_empty());
    let later = StoredRestorePoint {
        id: 20,
        hlc: 2_000,
        created_at_ms: 2,
    };
    let earlier = StoredRestorePoint {
        id: 10,
        hlc: 1_000,
        created_at_ms: 1,
    };
    catalog.put_restore_point(&later).unwrap();
    catalog.put_restore_point(&earlier).unwrap();
    catalog.put_restore_point(&earlier).unwrap();
    assert_eq!(catalog.list_restore_points().unwrap(), vec![earlier, later]);
}
