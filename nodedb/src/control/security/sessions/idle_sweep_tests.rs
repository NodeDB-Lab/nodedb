use super::*;

#[test]
fn no_deadline_when_both_zero() {
    assert_eq!(next_close_deadline_ms(0, 1_000_000, 0), None);
}

#[test]
fn idle_deadline_only() {
    // last_active_ms = 1000s, cap = 300s → deadline = 1300s in ms
    let dl = next_close_deadline_ms(0, 1_000_000, 300);
    assert_eq!(dl, Some(1_300_000));
}

#[test]
fn token_deadline_only() {
    let dl = next_close_deadline_ms(9_999_000, 1_000_000, 0);
    assert_eq!(dl, Some(9_999_000));
}

#[test]
fn picks_earlier_idle_over_token() {
    // idle fires at 1_300_000, token at 9_999_000 → idle wins
    let dl = next_close_deadline_ms(9_999_000, 1_000_000, 300);
    assert_eq!(dl, Some(1_300_000));
}

#[test]
fn picks_earlier_token_over_idle() {
    // token fires at 500_000, idle at 1_300_000 → token wins
    let dl = next_close_deadline_ms(500_000, 1_000_000, 300);
    assert_eq!(dl, Some(500_000));
}

#[test]
fn kill_reason_token_when_token_earlier() {
    let now = 600_000u64;
    let reason = kill_reason_for(500_000, 1_000_000, 300, now);
    assert_eq!(reason, KillReason::TokenExpired);
}

#[test]
fn kill_reason_idle_when_idle_fires() {
    let now = 1_400_000u64;
    // idle deadline = 1_300_000, token at 9_999_000 → idle
    let reason = kill_reason_for(9_999_000, 1_000_000, 300, now);
    assert_eq!(reason, KillReason::IdleTimeout);
}

#[test]
fn alive_when_not_expired() {
    let now = 100_000u64;
    let reason = kill_reason_for(9_999_000, 1_000_000, 300, now);
    assert_eq!(reason, KillReason::Alive);
}

fn registered(
    registry: &SessionRegistry,
    session_id: &str,
) -> tokio::sync::watch::Receiver<KillReason> {
    registry
        .register(
            session_id,
            &crate::control::security::sessions::SessionParams {
                user_id: 1,
                username: "u".to_string(),
                db_user: "u".to_string(),
                peer_addr: "127.0.0.1:1".to_string(),
                protocol: "test".to_string(),
                auth_method: "password".to_string(),
                tenant_id: 1,
                credential_version: 0,
                current_database: None,
                token_expiry_ms: None,
                api_key_id: None,
                token_claims: None,
            },
        )
        .expect("register")
}

#[test]
fn the_sweep_ends_an_expired_token_session_and_skips_nothing_else() {
    let registry = Arc::new(SessionRegistry::new());
    let expired = registered(&registry, "expired");
    let current = registered(&registry, "current");
    registry.set_token_expiry("expired", 1);

    sweep_once(&registry, 0);

    assert_eq!(*expired.borrow(), KillReason::TokenExpired);
    assert_eq!(*current.borrow(), KillReason::Alive);
}

/// The last-active clock has one-second steps, so the idle case waits it out.
#[test]
fn the_sweep_ends_an_idle_session_and_spares_a_busy_one() {
    let registry = Arc::new(SessionRegistry::new());
    let idle = registered(&registry, "idle");
    let busy = registered(&registry, "busy");
    registry.set_current_statement("busy", "stream".to_string());

    std::thread::sleep(Duration::from_millis(2_100));
    sweep_once(&registry, 1);

    assert_eq!(*idle.borrow(), KillReason::IdleTimeout);
    assert_eq!(*busy.borrow(), KillReason::Alive);
}

#[test]
fn a_database_idle_cap_overrides_the_global_cap() {
    let registry = Arc::new(SessionRegistry::new());
    let capped = registered(&registry, "capped");
    registry.set_idle_timeout_secs("capped", 1);

    std::thread::sleep(Duration::from_millis(2_100));
    sweep_once(&registry, 3_600);

    assert_eq!(*capped.borrow(), KillReason::IdleTimeout);
}
