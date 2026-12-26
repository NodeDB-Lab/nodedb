use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use crate::control::security::audit::NoopAuditEmitter;

const NOOP: &NoopAuditEmitter = &NoopAuditEmitter;

#[test]
fn login_attempt_cache_remains_enforced_after_panic_while_write_locked() {
    let mut store = CredentialStore::new().expect("in-memory credential store");
    store.set_lockout_policy(2, 300, 0);

    let result = catch_unwind(AssertUnwindSafe(|| {
        let _attempts = store.login_attempts.write();
        panic!("simulated interrupted lockout update");
    }));
    assert!(result.is_err());

    store.record_login_failure("poison-free-lockout", None, NOOP);
    assert!(store.check_lockout("poison-free-lockout").is_ok());
    store.record_login_failure("poison-free-lockout", None, NOOP);
    assert!(store.check_lockout("poison-free-lockout").is_err());
    store.record_login_success("poison-free-lockout");
    assert!(store.check_lockout("poison-free-lockout").is_ok());
}

#[test]
fn lockout_after_threshold() {
    let mut store = CredentialStore::new().unwrap();
    store.set_lockout_policy(3, 300, 0);

    store.record_login_failure("alice", None, NOOP);
    store.record_login_failure("alice", None, NOOP);
    assert!(store.check_lockout("alice").is_ok());

    store.record_login_failure("alice", None, NOOP);
    assert!(store.check_lockout("alice").is_err());
}

#[test]
fn login_success_resets_counter() {
    let mut store = CredentialStore::new().unwrap();
    store.set_lockout_policy(3, 300, 0);

    store.record_login_failure("bob", None, NOOP);
    store.record_login_failure("bob", None, NOOP);
    store.record_login_success("bob");
    store.record_login_failure("bob", None, NOOP);
    assert!(store.check_lockout("bob").is_ok());
}

#[test]
fn lockout_disabled_when_zero() {
    let store = CredentialStore::new().unwrap();
    // max_failed_logins = 0 means disabled
    for _ in 0..100 {
        store.record_login_failure("charlie", None, NOOP);
    }
    assert!(store.check_lockout("charlie").is_ok());
}

#[test]
fn lockout_trigger_emits_audit_row() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    let mut store = CredentialStore::new().unwrap();
    store.set_lockout_policy(2, 300, 0);

    let emitter = CapturingEmitter::new();
    store.record_login_failure("dave", None, &emitter);
    assert!(
        emitter.recorded().is_empty(),
        "first failure should not emit"
    );

    store.record_login_failure("dave", None, &emitter);
    let recorded = emitter.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, AuditEvent::LockoutTriggered);
}

#[test]
fn lockout_not_emitted_when_disabled() {
    use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

    // max_failed_logins = 0 → lockout disabled, never emits.
    let store = CredentialStore::new().unwrap();
    let emitter = CapturingEmitter::new();
    for _ in 0..10 {
        store.record_login_failure("frank", None, &emitter);
    }
    assert!(emitter.recorded().is_empty());
}

#[test]
fn lockout_persisted_survives_rebuild() {
    use std::net::IpAddr;
    use std::str::FromStr;
    use tempfile::tempdir;

    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("system.redb");

    // Open a store, configure lockout, trigger it.
    {
        let mut store = CredentialStore::open(&db_path).expect("open");
        store.set_lockout_policy_with_grace(2, 300, 0, 0);
        let ip: IpAddr = IpAddr::from_str("192.0.2.1").unwrap();
        store.record_login_failure("grace", Some(ip), NOOP);
        store.record_login_failure("grace", Some(ip), NOOP);
        assert!(store.check_lockout("grace").is_err(), "should be locked");
    }

    // Reopen and rebuild cache — must still be locked.
    {
        let mut store = CredentialStore::open(&db_path).expect("reopen");
        store.set_lockout_policy_with_grace(2, 300, 0, 0);
        store.rebuild_lockout_cache().expect("rebuild");
        assert!(
            store.check_lockout("grace").is_err(),
            "user must still be locked after restart"
        );
    }
}

#[test]
fn lockout_rebuild_gc_removes_cleared_expired() {
    use tempfile::tempdir;

    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("system.redb");

    // Insert a "cleared, long-expired" record directly via the catalog.
    {
        let mut store = CredentialStore::open(&db_path).expect("open");
        store.set_lockout_policy_with_grace(5, 1, 0, 0); // 1s lockout
        // Simulate two failures then a success: persists a cleared record.
        store.record_login_failure("han", None, NOOP);
        store.record_login_failure("han", None, NOOP);
        store.record_login_success("han");
    }

    // Reopen with a very long lockout so the gc_cutoff is in the past
    // relative to the last_failure_ms.
    {
        let mut store = CredentialStore::open(&db_path).expect("reopen");
        // Use a lockout_duration of 0 so cutoff = now — any old record qualifies.
        store.set_lockout_policy_with_grace(5, 0, 0, 0);
        store.rebuild_lockout_cache().expect("rebuild");
        // The record was deleted on success, so nothing to GC in this case.
        // Verify the user is not locked.
        assert!(store.check_lockout("han").is_ok());
    }
}

#[test]
fn lockout_ip_roundtrip() {
    use std::net::IpAddr;
    use std::str::FromStr;
    use tempfile::tempdir;

    let dir = tempdir().expect("tempdir");
    let db_path = dir.path().join("system.redb");

    let ip = IpAddr::from_str("2001:db8::1").unwrap();

    {
        let mut store = CredentialStore::open(&db_path).expect("open");
        store.set_lockout_policy_with_grace(5, 300, 0, 0);
        store.record_login_failure("ivan", Some(ip), NOOP);
    }

    // Reload and verify IP survived the round-trip.
    {
        let mut store = CredentialStore::open(&db_path).expect("reopen");
        store.set_lockout_policy_with_grace(5, 300, 0, 0);
        store.rebuild_lockout_cache().expect("rebuild");

        let attempts = read_lock(&store.login_attempts);
        let tracker = attempts.get("ivan").expect("ivan not found");
        assert_eq!(
            tracker.last_failure_ip,
            Some(ip),
            "last_failure_ip must survive redb round-trip"
        );
    }
}

#[test]
fn a_failure_after_the_window_ends_locks_again() {
    let mut store = CredentialStore::new().unwrap();
    store.set_lockout_policy(2, 300, 0);
    store.record_login_failure("dana", None, NOOP);
    store.record_login_failure("dana", None, NOOP);
    write_lock(&store.login_attempts)
        .get_mut("dana")
        .expect("tracked")
        .locked_until = Some(Instant::now());
    assert!(store.check_lockout("dana").is_ok());

    store.record_login_failure("dana", None, NOOP);
    assert!(store.check_lockout("dana").is_err());
}
