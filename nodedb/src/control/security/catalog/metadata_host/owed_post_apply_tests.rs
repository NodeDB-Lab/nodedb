use super::*;

#[test]
fn owed_row_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        assert_eq!(catalog.load_owed_post_apply().unwrap(), None);
        catalog.put_owed_post_apply(7, b"first").unwrap();
        catalog.put_owed_post_apply(9, b"second").unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(
        catalog.load_owed_post_apply().unwrap(),
        Some((9, b"second".to_vec()))
    );
}

#[test]
fn remove_keeps_a_row_of_another_entry() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    catalog.put_owed_post_apply(9, b"second").unwrap();
    catalog.remove_owed_post_apply(9, b"other").unwrap();
    catalog.remove_owed_post_apply(8, b"second").unwrap();
    assert_eq!(
        catalog.load_owed_post_apply().unwrap(),
        Some((9, b"second".to_vec()))
    );
    catalog.remove_owed_post_apply(9, b"second").unwrap();
    assert_eq!(catalog.load_owed_post_apply().unwrap(), None);
    catalog.remove_owed_post_apply(9, b"second").unwrap();
}
