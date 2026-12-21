use super::*;

#[test]
fn roundtrip_via_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    assert_eq!(catalog.load().unwrap(), 0);
    catalog.checkpoint_reserve(1025, 9).unwrap();
    assert_eq!(catalog.load().unwrap(), 1025);
    assert_eq!(catalog.load_reserve_index().unwrap(), 9);
}
