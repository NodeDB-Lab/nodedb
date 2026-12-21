use super::*;

#[test]
fn owed_groups_save_reload_and_remove() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    assert!(catalog.load_redo_snapshot_owed().expect("load").is_empty());

    catalog.save_redo_snapshot_owed(&[4, 9]).expect("save");
    catalog.save_redo_snapshot_owed(&[4]).expect("save again");
    assert_eq!(catalog.load_redo_snapshot_owed().expect("load"), vec![4, 9]);

    catalog.remove_redo_snapshot_owed(4).expect("remove");
    catalog
        .remove_redo_snapshot_owed(5)
        .expect("remove an absent row");
    assert_eq!(catalog.load_redo_snapshot_owed().expect("load"), vec![9]);
}
