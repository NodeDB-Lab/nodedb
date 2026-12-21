use super::*;

#[test]
fn watermark_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = WatermarkStore::open(dir.path()).unwrap();

    // First load returns ZERO.
    assert_eq!(store.load(0).unwrap(), Lsn::ZERO);
    assert_eq!(store.load(1).unwrap(), Lsn::ZERO);

    // Save and reload.
    store.save(0, Lsn::new(100)).unwrap();
    store.save(1, Lsn::new(200)).unwrap();
    assert_eq!(store.load(0).unwrap(), Lsn::new(100));
    assert_eq!(store.load(1).unwrap(), Lsn::new(200));

    // Overwrite.
    store.save(0, Lsn::new(500)).unwrap();
    assert_eq!(store.load(0).unwrap(), Lsn::new(500));
}

#[test]
fn load_all_cores() {
    let dir = tempfile::tempdir().unwrap();
    let store = WatermarkStore::open(dir.path()).unwrap();
    store.save(0, Lsn::new(10)).unwrap();
    store.save(1, Lsn::new(20)).unwrap();

    let all = store.load_all(3).unwrap();
    assert_eq!(all, vec![Lsn::new(10), Lsn::new(20), Lsn::ZERO]);
}

#[test]
fn survives_reopen() {
    let dir = tempfile::tempdir().unwrap();

    {
        let store = WatermarkStore::open(dir.path()).unwrap();
        store.save(0, Lsn::new(42)).unwrap();
    }

    // Reopen from same path.
    let store = WatermarkStore::open(dir.path()).unwrap();
    assert_eq!(store.load(0).unwrap(), Lsn::new(42));
}
