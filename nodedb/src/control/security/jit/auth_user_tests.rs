use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

fn test_user(id: &str) -> AuthUserRecord {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    AuthUserRecord {
        id: id.into(),
        username: format!("user_{id}"),
        email: format!("{id}@example.com"),
        tenant_id: 1,
        provider: "test".into(),
        first_seen: now,
        last_seen: now,
        is_active: true,
        status: AuthStatus::Active,
        is_external: true,
        synced_claims: HashMap::new(),
        escalation_suspensions: 0,
    }
}

#[test]
fn upsert_and_get() {
    let store = AuthUserStore::new();
    store.upsert(test_user("u1")).unwrap();
    let user = store.get("u1").unwrap();
    assert_eq!(user.username, "user_u1");
    assert!(user.is_active);
}

#[test]
fn deactivate_blocks_user() {
    let store = AuthUserStore::new();
    store.upsert(test_user("u1")).unwrap();
    assert!(store.is_active("u1"));

    store.deactivate("u1").unwrap();
    assert!(!store.is_active("u1"));
    assert_eq!(store.get_status("u1"), Some(AuthStatus::Deactivated));
}

#[test]
fn set_status() {
    let store = AuthUserStore::new();
    store.upsert(test_user("u1")).unwrap();

    store.set_status("u1", AuthStatus::ReadOnly).unwrap();
    assert_eq!(store.get_status("u1"), Some(AuthStatus::ReadOnly));
    assert!(store.is_active("u1")); // ReadOnly is still "active"

    store.set_status("u1", AuthStatus::Banned).unwrap();
    assert!(!store.is_active("u1"));
}

#[test]
fn list_filters_active() {
    let store = AuthUserStore::new();
    store.upsert(test_user("u1")).unwrap();
    store.upsert(test_user("u2")).unwrap();
    store.deactivate("u2").unwrap();

    assert_eq!(store.list(true).len(), 1);
    assert_eq!(store.list(false).len(), 2);
}

#[test]
fn auth_user_state_remains_enforced_after_panic_while_write_locked() {
    let store = AuthUserStore::new();
    store.upsert(test_user("existing")).unwrap();
    store.set_status("existing", AuthStatus::Banned).unwrap();

    let panic_result = catch_unwind(AssertUnwindSafe(|| {
        let _users = store.users.write();
        panic!("simulated interrupted JIT auth-user update");
    }));
    assert!(panic_result.is_err());

    // The existing denied status remains authoritative after the panic.
    assert_eq!(store.get_status("existing"), Some(AuthStatus::Banned));
    assert!(!store.is_active("existing"));

    // The cache remains mutable and readable for later authenticated users.
    store.upsert(test_user("later")).unwrap();
    store.set_status("later", AuthStatus::ReadOnly).unwrap();
    assert_eq!(store.get_status("later"), Some(AuthStatus::ReadOnly));
    assert!(store.get("later").is_some());
    assert!(store.is_active("later"));
}

#[test]
fn nonexistent_user_returns_none() {
    let store = AuthUserStore::new();
    assert!(store.get("nonexistent").is_none());
    assert!(!store.is_active("nonexistent"));
}

#[test]
fn namespaced_key_roundtrips_with_colons_in_provider_and_subject() {
    let provider = "https://idp.example.com:8443/v1";
    let subject = "urn:user:42:sub";
    let key = namespaced_auth_user_key(7, provider, subject);
    assert_eq!(parse_namespaced_key(&key), Some((7, provider, subject)));
    assert_eq!(
        parse_namespaced_key(&namespaced_auth_user_key(1, "", "42")),
        Some((1, LOCAL_PROVIDER, "42"))
    );
}

#[test]
fn namespaced_users_never_collide_across_tenants_or_providers() {
    let store = AuthUserStore::new();
    let mut t1_idp_a = test_user(&namespaced_auth_user_key(1, "idp-a", "42"));
    t1_idp_a.tenant_id = 1;
    t1_idp_a.provider = "idp-a".into();
    let mut t2_idp_a = test_user(&namespaced_auth_user_key(2, "idp-a", "42"));
    t2_idp_a.tenant_id = 2;
    t2_idp_a.provider = "idp-a".into();
    let mut t1_local = test_user(&namespaced_auth_user_key(1, LOCAL_PROVIDER, "42"));
    t1_local.tenant_id = 1;
    t1_local.provider = LOCAL_PROVIDER.into();
    t1_local.is_external = false;

    store.upsert(t1_idp_a).unwrap();
    store.upsert(t2_idp_a).unwrap();
    store.upsert(t1_local).unwrap();

    let k1 = namespaced_auth_user_key(1, "idp-a", "42");
    store.deactivate(&k1).unwrap();

    assert_eq!(
        store.get_status_for(1, "idp-a", "42"),
        Some(AuthStatus::Deactivated)
    );
    assert!(!store.is_active_for(1, "idp-a", "42"));
    assert_eq!(
        store.get_status_for(2, "idp-a", "42"),
        Some(AuthStatus::Active)
    );
    assert!(store.is_active_for(2, "idp-a", "42"));
    assert_eq!(
        store.get_status_for(1, LOCAL_PROVIDER, "42"),
        Some(AuthStatus::Active)
    );
    assert!(store.is_active_for(1, LOCAL_PROVIDER, "42"));
}

#[test]
fn prepare_mutations_do_not_mutate_local_and_reject_ambiguous_subject() {
    let store = AuthUserStore::new();
    let k1 = namespaced_auth_user_key(1, "idp-a", "shared-sub");
    let mut u1 = test_user(&k1);
    u1.username = "alice".into();
    u1.last_seen = 100;
    store.upsert(u1).unwrap();

    // Unique subject resolves and prepares without mutating in-memory state.
    let prepared = store.prepare_deactivate("shared-sub").unwrap().unwrap();
    assert_eq!(prepared.id, k1);
    assert!(!prepared.is_active);
    assert_eq!(prepared.status, AuthStatus::Deactivated.to_string());
    assert!(store.is_active(&k1));

    let prepared_status = store
        .prepare_set_status("alice", AuthStatus::ReadOnly)
        .unwrap()
        .unwrap();
    assert_eq!(prepared_status.status, AuthStatus::ReadOnly.to_string());
    assert_eq!(store.get_status(&k1), Some(AuthStatus::Active));

    // Adding another tenant/provider user with same subject makes bare subject ambiguous.
    let k2 = namespaced_auth_user_key(2, "idp-b", "shared-sub");
    let mut u2 = test_user(&k2);
    u2.tenant_id = 2;
    u2.username = "alice-t2".into();
    u2.is_active = false;
    u2.status = AuthStatus::Deactivated;
    u2.last_seen = 50;
    store.upsert(u2).unwrap();

    let err = store.prepare_deactivate("shared-sub").unwrap_err();
    assert!(matches!(err, crate::Error::BadRequest { .. }));
    // Full canonical key remains unambiguous.
    assert!(store.prepare_deactivate(&k1).unwrap().is_some());
    assert_eq!(store.purge_candidates(80), vec![k2]);
}

#[test]
fn from_stored_fails_closed_on_unknown_and_pending_statuses() {
    for (raw, expected_status) in [
        ("unknown_corrupt", AuthStatus::Suspended),
        ("", AuthStatus::Suspended),
        ("pending_verification", AuthStatus::PendingVerification),
        ("pending_deletion", AuthStatus::PendingDeletion),
    ] {
        let stored = StoredAuthUser {
            id: "u_bad".into(),
            username: "bad".into(),
            email: String::new(),
            tenant_id: 1,
            provider: "idp".into(),
            first_seen: 0,
            last_seen: 0,
            is_active: true,
            status: raw.into(),
            is_external: true,
            synced_claims: HashMap::new(),
            escalation_suspensions: 0,
        };
        let record = AuthUserRecord::from_stored(&stored);
        assert_eq!(record.status, expected_status);
        assert!(!record.is_active);
    }
}

#[test]
fn a_purge_keeps_a_banned_and_a_suspended_account() {
    let store = AuthUserStore::new();
    for (id, status) in [
        ("banned", AuthStatus::Banned),
        ("suspended", AuthStatus::Suspended),
        ("deactivated", AuthStatus::Deactivated),
        ("leaving", AuthStatus::PendingDeletion),
    ] {
        store.upsert(test_user(id)).unwrap();
        store.set_status(id, status).unwrap();
    }

    assert_eq!(store.purge_inactive(u64::MAX).unwrap(), 2);
    assert_eq!(store.get_status("banned"), Some(AuthStatus::Banned));
    assert_eq!(store.get_status("suspended"), Some(AuthStatus::Suspended));
    assert!(store.get("deactivated").is_none());
    assert!(store.get("leaving").is_none());
}
