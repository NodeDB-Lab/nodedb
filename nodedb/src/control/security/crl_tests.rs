use super::*;

#[test]
fn empty_crl_store() {
    let store = CrlStore::new();
    assert_eq!(store.revoked_count(), 0);
    assert!(!store.is_revoked("DEADBEEF"));
}

#[test]
fn manual_serial_check() {
    let mut store = CrlStore::new();
    store.revoked_serials.insert("0A".into());
    store.revoked_serials.insert("FF".into());

    assert!(store.is_revoked("0A"));
    assert!(store.is_revoked("FF"));
    assert!(!store.is_revoked("0B"));
}

#[test]
fn revocation_remains_enforced_after_panic_while_write_locked() {
    let shared = Arc::new(RwLock::new(CrlStore::new()));
    shared.write().revoked_serials.insert("ABCD".into());

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = shared.write();
        panic!("simulated interrupted CRL update");
    }));
    assert!(outcome.is_err());
    assert!(check_revocation(&shared, "ABCD"));
}

#[test]
fn shared_crl_no_path() {
    let result = load_shared_crl(None).unwrap();
    assert!(result.is_none());
}

#[test]
fn shared_crl_nonexistent_path() {
    let result = load_shared_crl(Some(Path::new("/nonexistent/crl.pem")));
    assert!(result.is_err());
}

#[test]
fn revocation_check_thread_safe() {
    let store = Arc::new(RwLock::new(CrlStore::new()));
    store.write().revoked_serials.insert("AA".into());

    assert!(check_revocation(&store, "AA"));
    assert!(!check_revocation(&store, "BB"));
}
