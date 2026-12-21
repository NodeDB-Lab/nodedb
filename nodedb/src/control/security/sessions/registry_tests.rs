use super::*;

fn params(user_id: u64, addr: &str, proto: &str) -> SessionParams {
    SessionParams {
        user_id,
        username: format!("user_{user_id}"),
        db_user: format!("user_{user_id}"),
        peer_addr: addr.to_string(),
        protocol: proto.to_string(),
        auth_method: "password".to_string(),
        tenant_id: 1,
        credential_version: 0,
        current_database: None,
        token_expiry_ms: None,
        api_key_id: None,
        token_claims: None,
    }
}

#[test]
fn a_stored_user_kill_leaves_an_oidc_session_with_an_equal_number() {
    let reg = SessionRegistry::new();
    let stored = reg
        .register("s1", &params(7, "10.0.0.1:1", "native"))
        .unwrap();
    let mut external = params(7, "10.0.0.2:1", "native");
    external.auth_method = AUTH_METHOD_OIDC.to_string();
    let external = reg.register("s2", &external).unwrap();

    assert_eq!(
        reg.kill_sessions_for_stored_user(7, KillReason::UserDropped),
        1
    );

    assert_eq!(*stored.borrow(), KillReason::UserDropped);
    assert_eq!(*external.borrow(), KillReason::Alive);
}

#[test]
fn an_oidc_user_kill_leaves_a_stored_user_with_an_equal_number() {
    let reg = SessionRegistry::new();
    let stored = reg
        .register("s1", &params(7, "10.0.0.1:1", "native"))
        .unwrap();
    let mut external = params(7, "10.0.0.2:1", "native");
    external.auth_method = AUTH_METHOD_OIDC.to_string();
    let external = reg.register("s2", &external).unwrap();

    assert_eq!(reg.kill_sessions_for_oidc_user(7, KillReason::AdminKill), 1);

    assert_eq!(*stored.borrow(), KillReason::Alive);
    assert_eq!(*external.borrow(), KillReason::AdminKill);
}

#[test]
fn an_api_key_kill_ends_the_sessions_of_that_key_only() {
    let reg = SessionRegistry::new();
    let mut first = params(7, "10.0.0.1:1", "native");
    first.api_key_id = Some("key-a".to_string());
    let mut second = params(7, "10.0.0.1:2", "native");
    second.api_key_id = Some("key-b".to_string());
    let first = reg.register("s1", &first).unwrap();
    let second = reg.register("s2", &second).unwrap();

    assert_eq!(
        reg.kill_sessions_for_api_key("key-a", KillReason::AdminKill),
        1
    );

    assert_eq!(*first.borrow(), KillReason::AdminKill);
    assert_eq!(*second.borrow(), KillReason::Alive);
}

#[test]
fn a_blacklist_kill_matches_the_set_the_entry_refuses() {
    let reg = SessionRegistry::new();
    let stored = reg
        .register("s1", &params(42, "10.0.0.1:1", "native"))
        .unwrap();
    let mut oidc = params(42, "10.0.0.2:1", "native");
    oidc.auth_method = AUTH_METHOD_OIDC.to_string();
    let oidc = reg.register("s2", &oidc).unwrap();
    // An OIDC username is its token's subject, so it can read as a number.
    let mut named = params(43, "10.0.0.3:1", "native");
    named.db_user = "42".to_string();
    let named = reg.register("s3", &named).unwrap();

    assert_eq!(
        reg.kill_sessions_for_blacklisted_user("alice", KillReason::AdminKill),
        0
    );
    assert_eq!(
        reg.kill_sessions_for_blacklisted_user("042", KillReason::AdminKill),
        0,
        "an entry key is the exact decimal form"
    );
    assert_eq!(*stored.borrow(), KillReason::Alive);

    assert_eq!(
        reg.kill_sessions_for_blacklisted_user("42", KillReason::AdminKill),
        2
    );
    assert_eq!(*stored.borrow(), KillReason::AdminKill);
    assert_eq!(*oidc.borrow(), KillReason::AdminKill);
    assert_eq!(*named.borrow(), KillReason::Alive);

    // A token with no `user_id` claim goes by its subject.
    let mut subject = params(0, "10.0.0.4:1", "native");
    subject.db_user = "sub-a".to_string();
    subject.auth_method = AUTH_METHOD_OIDC.to_string();
    let subject = reg.register("s4", &subject).unwrap();
    assert_eq!(
        reg.kill_sessions_for_blacklisted_user("sub-a", KillReason::AdminKill),
        1
    );
    assert_eq!(*subject.borrow(), KillReason::AdminKill);
}

#[test]
fn a_tenant_in_database_kill_leaves_the_tenants_other_databases() {
    let reg = SessionRegistry::new();
    let mut moved = params(1, "10.0.0.1:1", "native");
    moved.current_database = Some(DatabaseId::new(70));
    let mut elsewhere = params(2, "10.0.0.1:2", "native");
    elsewhere.current_database = Some(DatabaseId::new(71));
    let moved = reg.register("s1", &moved).unwrap();
    let elsewhere = reg.register("s2", &elsewhere).unwrap();

    let killed =
        reg.kill_sessions_for_tenant_in_database(1, DatabaseId::new(70), KillReason::AdminKill);

    assert_eq!(killed, 1);
    assert_eq!(*moved.borrow(), KillReason::AdminKill);
    assert_eq!(*elsewhere.borrow(), KillReason::Alive);
}

#[test]
fn an_ip_kill_compares_the_whole_ip() {
    let reg = SessionRegistry::new();
    let near = reg
        .register("s1", &params(1, "10.0.0.12:1", "native"))
        .unwrap();

    assert_eq!(
        reg.kill_sessions_for_ip(KillReason::AdminKill, |ip| ip == "10.0.0.1"),
        0
    );
    assert_eq!(*near.borrow(), KillReason::Alive);
}

#[test]
fn active_sessions_register_unregister() {
    let reg = SessionRegistry::new();
    let rx = reg
        .register("s1", &params(42, "10.0.0.1:5000", "native"))
        .unwrap();
    assert!(!rx.has_changed().unwrap_or(false));
    assert_eq!(reg.count(None), 1);
    assert_eq!(reg.count(Some(42)), 1);
    reg.unregister("s1");
    assert_eq!(reg.count(None), 0);
}

#[test]
fn max_active_sessions_over_cap_rejects() {
    let reg = SessionRegistry::with_cap(2);

    reg.register("s1", &params(1, "10.0.0.1:5000", "native"))
        .unwrap();
    reg.register("s2", &params(2, "10.0.0.2:5000", "native"))
        .unwrap();

    // Third registration must fail.
    let result = reg.register("s3", &params(3, "10.0.0.3:5000", "native"));
    assert!(
        result.is_err(),
        "over-cap registration must return SessionCapExceeded"
    );

    // Existing sessions still alive.
    assert_eq!(reg.count(None), 2);
}

#[test]
fn session_hard_revoke_close() {
    let reg = SessionRegistry::new();
    let mut rx = reg
        .register("s1", &params(99, "10.0.0.1:5000", "native"))
        .unwrap();
    assert!(!rx.has_changed().unwrap_or(false));

    let killed = reg.kill_sessions_for_stored_user(99, KillReason::UserDropped);
    assert_eq!(killed, 1);
    assert!(rx.has_changed().unwrap_or(false));
    assert_eq!(*rx.borrow_and_update(), KillReason::UserDropped);
}

/// A tenant kill names sessions by their tenant, never by a user id that
/// happens to hold the same number.
#[test]
fn a_tenant_kill_ends_the_tenants_sessions_only() {
    let reg = SessionRegistry::new();
    let mut in_tenant = params(5, "10.0.0.1:5000", "native");
    in_tenant.tenant_id = 7;
    let mut user_with_tenants_number = params(7, "10.0.0.1:5001", "native");
    user_with_tenants_number.tenant_id = 8;
    let in_tenant = reg.register("s1", &in_tenant).unwrap();
    let other = reg.register("s2", &user_with_tenants_number).unwrap();

    assert_eq!(reg.kill_sessions_for_tenant(7, KillReason::AdminKill), 1);

    assert_eq!(*in_tenant.borrow(), KillReason::AdminKill);
    assert_eq!(*other.borrow(), KillReason::Alive);
}

#[test]
fn kill_by_ip() {
    let reg = SessionRegistry::new();
    let _rx1 = reg
        .register("s1", &params(1, "10.0.0.1:5000", "native"))
        .unwrap();
    let _rx2 = reg
        .register("s2", &params(2, "10.0.0.1:5001", "pgwire"))
        .unwrap();
    let _rx3 = reg
        .register("s3", &params(3, "192.168.1.1:5000", "http"))
        .unwrap();

    let killed = reg.kill_sessions_for_ip(KillReason::AdminKill, |ip| ip == "10.0.0.1");
    assert_eq!(killed, 2);
}

#[test]
fn show_sessions_lists_active() {
    let reg = SessionRegistry::new();
    reg.register("sess-abc", &params(7, "127.0.0.1:1234", "pgwire"))
        .unwrap();

    let all = reg.list_all();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].session_id, "sess-abc");
    assert_eq!(all[0].user_id, 7);
    assert_eq!(all[0].protocol, "pgwire");
}

#[test]
fn kill_session_by_id_returns_db() {
    let reg = SessionRegistry::new();
    let _rx = reg
        .register("s1", &params(5, "10.0.0.1:5000", "native"))
        .unwrap();

    let result = reg.kill_session_by_id("s1", KillReason::AdminKill);
    assert!(result.is_some());

    let not_found = reg.kill_session_by_id("does-not-exist", KillReason::AdminKill);
    assert!(not_found.is_none());
}

#[test]
fn kill_session_by_id_unknown_returns_none() {
    let reg = SessionRegistry::new();
    assert!(
        reg.kill_session_by_id("ghost", KillReason::AdminKill)
            .is_none()
    );
}

#[test]
fn per_user_connection_cap_enforced_across_protocols_and_released_on_unregister() {
    let reg = SessionRegistry::with_caps(0, 2);
    assert_eq!(reg.cap(), 0);
    assert_eq!(reg.per_user_cap(), 2);

    let pg = params(7, "10.0.0.1:1", "pgwire");
    let mut ws = params(7, "10.0.0.1:2", "websocket");
    ws.auth_method = "api_key".to_string();
    let mut resp = params(7, "10.0.0.1:3", "resp");
    resp.auth_method = "cleartext_password".to_string();

    reg.register("s1", &pg).expect("1st session for user 7");
    reg.register("s2", &ws).expect("2nd session for user 7");

    // Replacing an already-registered session_id does not fail at cap.
    reg.register("s2", &ws)
        .expect("re-registering s2 keeps slot count at 2");

    let err = reg
        .register("s3", &resp)
        .expect_err("3rd session for user 7 must be rejected");
    assert!(err.is_per_user());
    assert_eq!(err.cap, 2);
    assert!(matches!(
        crate::Error::from(err),
        crate::Error::UserConnectionCapExceeded { cap: 2 }
    ));

    // Different user is unaffected.
    reg.register("b1", &params(8, "10.0.0.2:1", "pgwire"))
        .expect("user 8 unaffected");

    // OIDC user with matching numeric id is an independent identity space.
    let mut oidc = params(7, "10.0.0.3:1", "http");
    oidc.auth_method = AUTH_METHOD_OIDC.to_string();
    reg.register("o1", &oidc)
        .expect("OIDC user 7 is isolated from stored user 7");
    reg.register("o2", &oidc).expect("2nd OIDC session allowed");
    assert!(
        reg.register("o3", &oidc)
            .expect_err("3rd OIDC rejected")
            .is_per_user()
    );

    // Dropping one slot lets stored user 7 open another session.
    reg.unregister("s1");
    reg.register("s3", &resp)
        .expect("unregister frees a per-user slot");
}

#[test]
fn global_cap_distinct_from_per_user_cap() {
    let reg = SessionRegistry::with_caps(2, 5);
    reg.register("s1", &params(1, "10.0.0.1:1", "pgwire"))
        .unwrap();
    reg.register("s2", &params(2, "10.0.0.2:1", "pgwire"))
        .unwrap();

    let err = reg
        .register("s3", &params(3, "10.0.0.3:1", "pgwire"))
        .expect_err("global cap exceeded");
    assert!(!err.is_per_user());
    assert_eq!(err.cap, 2);
    assert!(matches!(
        crate::Error::from(err),
        crate::Error::SessionCapExceeded { cap: 2 }
    ));
}

#[test]
fn concurrent_registers_respect_per_user_cap() {
    let reg = std::sync::Arc::new(SessionRegistry::with_caps(0, 3));
    let mut handles = Vec::new();
    for i in 0..16 {
        let reg = std::sync::Arc::clone(&reg);
        handles.push(std::thread::spawn(move || {
            reg.register(&format!("s{i}"), &params(9, "10.0.0.9:1", "pgwire"))
        }));
    }
    let mut accepted = Vec::new();
    let mut rejected = 0usize;
    for h in handles {
        match h.join().expect("thread panicked") {
            Ok(rx) => accepted.push(rx),
            Err(err) => {
                assert!(err.is_per_user());
                rejected += 1;
            }
        }
    }
    assert_eq!(accepted.len(), 3);
    assert_eq!(rejected, 13);
    assert_eq!(reg.count(Some(9)), 3);
}
