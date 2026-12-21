use super::*;
use crate::control::security::auth_context::generate_session_id;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};

fn ctx(tenant: u64, user: &str) -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        1,
        user,
        TenantId::new(tenant),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        None,
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![
            nodedb_types::id::DatabaseId::DEFAULT,
        ]),
    );
    AuthContext::from_identity(&identity, generate_session_id().unwrap())
}

fn fp(tenant: u64, a: u8, b: u8, c: u8, d: u8) -> ClientFingerprint {
    ClientFingerprint::new(TenantId::new(tenant), IpAddr::V4(Ipv4Addr::new(a, b, c, d)))
}

#[test]
fn resolve_and_invalidate_survive_panic_while_session_cache_is_write_locked() {
    let store = SessionHandleStore::new(3600);
    let origin = fp(1, 10, 0, 0, 5);
    let handle = store.create(ctx(1, "alice"), origin).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _sessions = store.sessions.write();
        panic!("simulated interrupted session-handle cache update");
    }));
    assert!(result.is_err());
    assert!(matches!(
        store.resolve(&handle, "connection", &origin),
        ResolveOutcome::Resolved(_)
    ));
    assert!(store.invalidate(&handle));
    assert!(matches!(
        store.resolve(&handle, "connection", &origin),
        ResolveOutcome::Miss
    ));
}

#[test]
fn create_then_resolve_with_matching_fingerprint() {
    let store = SessionHandleStore::new(3600);
    let origin = fp(1, 10, 0, 0, 5);
    let handle = store.create(ctx(1, "alice"), origin).unwrap();
    match store.resolve(&handle, "c1", &origin) {
        ResolveOutcome::Resolved(ctx) => assert_eq!(ctx.username, "alice"),
        other => panic!("expected Resolved, got {other:?}"),
    }
}

#[test]
fn unknown_handle_is_miss() {
    let store = SessionHandleStore::new(3600);
    match store.resolve("nds_nonexistent", "c1", &fp(1, 10, 0, 0, 5)) {
        ResolveOutcome::Miss => {}
        other => panic!("expected Miss, got {other:?}"),
    }
}

#[test]
fn expired_handle_is_miss() {
    let store = SessionHandleStore::new(0);
    let origin = fp(1, 10, 0, 0, 5);
    let handle = store.create(ctx(1, "alice"), origin).unwrap();
    matches!(store.resolve(&handle, "c1", &origin), ResolveOutcome::Miss);
}

#[test]
fn invalidate_removes_handle() {
    let store = SessionHandleStore::new(3600);
    let origin = fp(1, 10, 0, 0, 5);
    let handle = store.create(ctx(1, "alice"), origin).unwrap();
    assert!(store.invalidate(&handle));
    matches!(store.resolve(&handle, "c1", &origin), ResolveOutcome::Miss);
}

#[test]
fn fingerprint_mismatch_emits_audit_and_counts_as_miss() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let store = SessionHandleStore::new(3600).with_fingerprint_mode(FingerprintMode::Strict);
    let sink = Arc::clone(&events);
    store.set_audit_hook(move |e| sink.lock().unwrap().push(e));

    let handle = store.create(ctx(1, "alice"), fp(1, 10, 0, 0, 5)).unwrap();
    matches!(
        store.resolve(&handle, "c1", &fp(1, 10, 0, 0, 6)),
        ResolveOutcome::Miss
    );

    let emitted = events.lock().unwrap();
    assert!(
        emitted
            .iter()
            .any(|e| matches!(e, AuditEvent::SessionHandleFingerprintMismatch))
    );
    assert!(store.miss_total_for_tenant(TenantId::new(1)) >= 1);
}

#[test]
fn subnet_mode_tolerates_ipv4_24() {
    let store = SessionHandleStore::new(3600).with_fingerprint_mode(FingerprintMode::Subnet);
    let handle = store.create(ctx(1, "alice"), fp(1, 10, 0, 0, 5)).unwrap();
    matches!(
        store.resolve(&handle, "c1", &fp(1, 10, 0, 0, 99)),
        ResolveOutcome::Resolved(_)
    );
}

#[test]
fn disabled_mode_skips_ip_check() {
    let store = SessionHandleStore::new(3600).with_fingerprint_mode(FingerprintMode::Disabled);
    let handle = store.create(ctx(1, "alice"), fp(1, 10, 0, 0, 5)).unwrap();
    matches!(
        store.resolve(&handle, "c1", &fp(1, 192, 168, 1, 1)),
        ResolveOutcome::Resolved(_)
    );
}

#[test]
fn rate_limit_returns_rate_limited_after_threshold() {
    let store = SessionHandleStore::new(3600).with_rate_limit(3, Duration::from_secs(60));
    let caller = fp(1, 10, 0, 0, 5);
    for _ in 0..3 {
        let _ = store.resolve("nds_bogus", "c1", &caller);
    }
    matches!(
        store.resolve("nds_bogus", "c1", &caller),
        ResolveOutcome::RateLimited
    );
}

#[test]
fn miss_spike_emits_audit_event_once() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let store = SessionHandleStore::new(3600)
        .with_rate_limit(1000, Duration::from_secs(60))
        .with_miss_spike_threshold(5, Duration::from_secs(60));
    let sink = Arc::clone(&events);
    store.set_audit_hook(move |e| sink.lock().unwrap().push(e));

    let caller = fp(1, 10, 0, 0, 5);
    for _ in 0..20 {
        let _ = store.resolve("nds_bogus", "c1", &caller);
    }

    let emitted = events.lock().unwrap();
    let spikes = emitted
        .iter()
        .filter(|e| matches!(e, AuditEvent::SessionHandleResolveMissSpike))
        .count();
    assert_eq!(spikes, 1, "expected exactly one spike event, got {spikes}");
}

#[test]
fn miss_counter_tagged_by_tenant() {
    let store = SessionHandleStore::new(3600).with_rate_limit(1000, Duration::from_secs(60));
    for _ in 0..5 {
        let _ = store.resolve("nds_bogus", "c1", &fp(7, 10, 0, 0, 5));
    }
    for _ in 0..3 {
        let _ = store.resolve("nds_bogus", "c2", &fp(9, 10, 0, 0, 5));
    }
    assert_eq!(store.miss_total_for_tenant(TenantId::new(7)), 5);
    assert_eq!(store.miss_total_for_tenant(TenantId::new(9)), 3);
    assert_eq!(store.miss_total_for_tenant(TenantId::new(99)), 0);
}

#[test]
fn hit_does_not_increment_miss_counter() {
    let store = SessionHandleStore::new(3600).with_fingerprint_mode(FingerprintMode::Disabled);
    let handle = store.create(ctx(1, "alice"), fp(1, 10, 0, 0, 5)).unwrap();
    for _ in 0..5 {
        let _ = store.resolve(&handle, "c1", &fp(1, 10, 0, 0, 5));
    }
    assert_eq!(store.miss_total_for_tenant(TenantId::new(1)), 0);
}

#[test]
fn generated_handle_has_nds_prefix_and_128_bit_payload() {
    let h = generate_handle().unwrap();
    assert!(h.starts_with("nds_"));
    let rest = h.strip_prefix("nds_").unwrap();
    assert_eq!(rest.len(), 32);
    assert!(rest.chars().all(|c| c.is_ascii_hexdigit()));
}
