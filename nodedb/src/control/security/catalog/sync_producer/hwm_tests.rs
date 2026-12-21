use super::*;

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

#[test]
fn fresh_hwm_returns_zero() {
    let (_dir, cat) = open();
    assert_eq!(cat.get_producer_hwm().unwrap(), 0);
}

#[test]
fn put_hwm_then_get_roundtrip() {
    let (_dir, cat) = open();
    cat.put_producer_hwm(42).unwrap();
    assert_eq!(cat.get_producer_hwm().unwrap(), 42);
    cat.put_producer_hwm(1_000_000_000).unwrap();
    assert_eq!(cat.get_producer_hwm().unwrap(), 1_000_000_000);
}

#[test]
fn hwm_persists_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.put_producer_hwm(7777).unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    assert_eq!(cat.get_producer_hwm().unwrap(), 7777);
}
