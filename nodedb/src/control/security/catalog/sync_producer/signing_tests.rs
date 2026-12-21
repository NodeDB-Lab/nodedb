use super::*;

#[test]
fn crdt_signing_key_is_stable_and_tenant_user_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let root = [0x5a; 32];
    let first = {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.configure_crdt_signing_root(Some(root)).unwrap();
        let first = cat.get_or_create_crdt_signing_key(5, 9).unwrap();
        assert_eq!(cat.get_or_create_crdt_signing_key(5, 9).unwrap(), first);
        assert_ne!(cat.get_or_create_crdt_signing_key(5, 10).unwrap(), first);
        first
    };
    let cat = SystemCatalog::open(&path).unwrap();
    cat.configure_crdt_signing_root(Some(root)).unwrap();
    assert_eq!(cat.get_crdt_signing_key(5, 9).unwrap(), Some(first));
}

#[test]
fn signing_root_fingerprint_rejects_silent_root_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog
            .configure_crdt_signing_root(Some([0x11; 32]))
            .unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    let error = catalog
        .configure_crdt_signing_root(Some([0x22; 32]))
        .unwrap_err();
    assert!(matches!(error, crate::Error::Config { .. }));
}
