use super::*;

#[test]
fn handle_roundtrip_via_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let catalog = Arc::new(SystemCatalog::open(&dir.path().join("system.redb")).unwrap());
    let p = SystemCatalogHwm::new(catalog);
    assert_eq!(p.load().unwrap(), 0);
    p.checkpoint(123).unwrap();
    assert_eq!(p.load().unwrap(), 123);
}
