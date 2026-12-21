use super::*;

#[test]
fn fresh_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), 0);
}

#[test]
fn put_then_get_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).unwrap();
    catalog.put_surrogate_hwm(42).unwrap();
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), 42);
    catalog.put_surrogate_hwm(1_000_000).unwrap();
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), 1_000_000);
}

#[test]
fn reserve_state_fresh_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.get_surrogate_reserve_index().unwrap(), 0);
}

#[test]
fn reserve_state_atomic_roundtrip_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog.put_surrogate_reserve_state(8192, 42).unwrap();
        // Both keys written in one txn — readable via the existing
        // hwm reader (tests rely on get_surrogate_hwm) and the cursor.
        assert_eq!(catalog.get_surrogate_hwm().unwrap(), 8192);
        assert_eq!(catalog.get_surrogate_reserve_index().unwrap(), 42);
    }
    // Survives reopen.
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), 8192);
    assert_eq!(catalog.get_surrogate_reserve_index().unwrap(), 42);
}

#[test]
fn persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog.put_surrogate_hwm(7777).unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(catalog.get_surrogate_hwm().unwrap(), 7777);
}
