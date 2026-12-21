use super::*;

const DB: u64 = 0;

#[test]
fn guard_increments_and_decrements() {
    let q = CollectionQuiesce::new();
    assert_eq!(q.open_scans(DB, 1, "c"), 0);
    {
        let _g = q.try_start_scan(DB, 1, "c").unwrap();
        assert_eq!(q.open_scans(DB, 1, "c"), 1);
    }
    assert_eq!(q.open_scans(DB, 1, "c"), 0);
}

#[test]
fn multiple_concurrent_guards() {
    let q = CollectionQuiesce::new();
    let g1 = q.try_start_scan(DB, 1, "c").unwrap();
    let g2 = q.try_start_scan(DB, 1, "c").unwrap();
    let g3 = q.try_start_scan(DB, 1, "c").unwrap();
    assert_eq!(q.open_scans(DB, 1, "c"), 3);
    drop(g2);
    assert_eq!(q.open_scans(DB, 1, "c"), 2);
    drop(g1);
    drop(g3);
    assert_eq!(q.open_scans(DB, 1, "c"), 0);
}

#[test]
fn drain_rejects_new_scans() {
    let q = CollectionQuiesce::new();
    let _hold = q.begin_drain(DB, 1, "c");
    let err = q.try_start_scan(DB, 1, "c").unwrap_err();
    assert_eq!(err, ScanStartError::Draining);
    assert!(q.is_draining(DB, 1, "c"));
}

#[test]
fn drain_does_not_affect_other_scopes() {
    let q = CollectionQuiesce::new();
    let _hold = q.begin_drain(DB, 1, "c");
    assert!(q.try_start_scan(DB, 1, "other").is_ok());
    assert!(q.try_start_scan(DB, 2, "c").is_ok());
    assert!(q.try_start_scan(1, 1, "c").is_ok());
}

#[test]
fn explicit_release_matches_drop() {
    let q = CollectionQuiesce::new();
    let g = q.try_start_scan(DB, 1, "c").unwrap();
    assert_eq!(q.open_scans(DB, 1, "c"), 1);
    g.release();
    assert_eq!(q.open_scans(DB, 1, "c"), 0);
}
