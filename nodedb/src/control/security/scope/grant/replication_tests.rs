use super::*;

fn params<'a>(scope: &'a str, grantee_type: &'a str, grantee_id: &'a str) -> ScopeGrantParams<'a> {
    ScopeGrantParams {
        scope_name: scope,
        grantee_type,
        grantee_id,
        granted_by: "admin",
        expires_at: 0,
        grace_period_secs: 0,
        on_expire_action: "",
        conditions: Vec::new(),
    }
}

fn install(store: &ScopeGrantStore, p: ScopeGrantParams<'_>) {
    let stored = store.prepare_grant(p).expect("prepare");
    store.install_replicated_grant(&stored);
}

#[test]
fn renew_refuses_an_extension_past_the_clock_range() {
    let store = ScopeGrantStore::new();
    let mut p = params("profile:read", "user", "u1");
    p.expires_at = now_secs() + 3_600;
    install(&store, p);
    let err = store
        .prepare_renew("profile:read", "user", "u1", u64::MAX)
        .err()
        .expect("an overflowing extension is refused");
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
    assert!(matches!(
        store.prepare_renew("profile:read", "user", "u1", 60),
        Ok(RenewOutcome::Extend(_))
    ));
}

#[test]
fn expiring_within_a_window_past_the_clock_range_lists_the_grant() {
    let store = ScopeGrantStore::new();
    let mut p = params("profile:read", "user", "u1");
    p.expires_at = now_secs() + 3_600;
    install(&store, p);
    assert_eq!(store.expiring_within(u64::MAX).len(), 1);
}

#[test]
fn grant_and_check() {
    let store = ScopeGrantStore::new();
    install(&store, params("profile:read", "user", "u1"));

    assert!(store.has_scope("u1", &[], "profile:read"));
    assert!(!store.has_scope("u1", &[], "orders:write"));
    assert!(!store.has_scope("u2", &[], "profile:read"));
}

#[test]
fn org_scope_inheritance() {
    let store = ScopeGrantStore::new();
    install(&store, params("pro:all", "org", "acme"));

    // User u1 is member of acme → inherits pro:all.
    assert!(store.has_scope("u1", &["acme".into()], "pro:all"));
    // User u2 is NOT member → doesn't inherit.
    assert!(!store.has_scope("u2", &[], "pro:all"));
}

#[test]
fn effective_scopes_union() {
    let store = ScopeGrantStore::new();
    install(&store, params("scope_a", "user", "u1"));
    install(&store, params("scope_b", "org", "acme"));
    install(&store, params("scope_c", "org", "beta"));

    let effective = store.effective_scopes("u1", &["acme".into()]);
    assert!(effective.contains("scope_a")); // Direct user grant.
    assert!(effective.contains("scope_b")); // Via acme org.
    assert!(!effective.contains("scope_c")); // Not member of beta.
}

#[test]
fn replicated_revoke_removes_grant() {
    let store = ScopeGrantStore::new();
    install(&store, params("s1", "user", "u1"));
    assert!(store.has_scope("u1", &[], "s1"));

    assert!(store.install_replicated_revoke("s1", "user", "u1"));
    assert!(!store.has_scope("u1", &[], "s1"));
    // Revoking again reports that nothing was there to remove.
    assert!(!store.install_replicated_revoke("s1", "user", "u1"));
}

/// `prepare_grant` is the proposal builder: it must not make the grant
/// visible, or a failed propose leaves the proposing node
/// authorizing on a grant no other node has.
#[test]
fn prepare_grant_does_not_install() {
    let store = ScopeGrantStore::new();
    let stored = store
        .prepare_grant(params("s1", "user", "u1"))
        .expect("prepare");
    assert_eq!(stored.scope_name, "s1");
    assert_eq!(store.count(), 0);
    assert!(!store.has_scope("u1", &[], "s1"));
}

#[test]
fn renew_extends_from_the_later_of_now_and_current_expiry() {
    let store = ScopeGrantStore::new();
    let future = now_secs() + 1_000;
    install(
        &store,
        ScopeGrantParams {
            expires_at: future,
            ..params("s1", "user", "u1")
        },
    );

    let outcome = store.prepare_renew("s1", "user", "u1", 500).expect("renew");
    match outcome {
        RenewOutcome::Extend(stored) => assert_eq!(stored.expires_at, future + 500),
        _ => panic!("expected an extension"),
    }
    // Still pure: the in-memory grant keeps its original expiry until the
    // replicated put lands.
    assert_eq!(store.scope_expires_at("s1", "user", "u1"), future);
}

#[test]
fn renew_reports_missing_and_permanent_grants() {
    let store = ScopeGrantStore::new();
    assert!(matches!(
        store.prepare_renew("s1", "user", "u1", 500).expect("renew"),
        RenewOutcome::NotFound
    ));

    install(&store, params("s1", "user", "u1"));
    assert!(matches!(
        store.prepare_renew("s1", "user", "u1", 500).expect("renew"),
        RenewOutcome::AlreadyPermanent
    ));
}
