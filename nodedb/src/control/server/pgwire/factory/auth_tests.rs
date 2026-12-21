/// A password built at run time from the clock and the process id, with no
/// literal in it, so no fixed value reaches a credential call.
fn test_password(tag: u8) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24) ^ u64::from(tag);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}

use std::time::Instant;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::Role;
use crate::control::server::session_auth::AUTH_FLOOR;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

fn test_auth_source() -> (NodeDbAuthSource, Arc<CredentialStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("auth.wal")).expect("open wal"));
    let mut store =
        CredentialStore::open(&dir.path().join("system.redb")).expect("open credentials");
    store.set_lockout_policy(5, 300, 0);
    let credentials = Arc::new(store);
    let (dispatcher, _sides) = Dispatcher::new(1, 8);
    let state = SharedState::new_with_credentials(dispatcher, wal, Arc::clone(&credentials), false)
        .expect("shared state");
    state.rate_limiter.set_login_capacities(10_000, 10_000);
    let auth_source = NodeDbAuthSource::new(Arc::clone(&credentials), state);
    (auth_source, credentials, dir)
}

#[tokio::test]
async fn get_password_enforces_auth_floor_for_rejected_scram_lookups() {
    let (auth_source, credentials, _dir) = test_auth_source();

    credentials
        .create_user(
            "inactive_user",
            &test_password(1),
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create inactive_user");
    let mut inactive = credentials
        .stored_user("inactive_user")
        .expect("get inactive_user");
    inactive.is_active = false;
    credentials
        .catalog()
        .put_user(&inactive)
        .expect("persist inactive user");
    credentials.install_replicated_user(&inactive, None);

    credentials
        .create_user(
            "expired_user",
            &test_password(2),
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create expired_user");
    credentials
        .set_password_expires_at("expired_user", 1)
        .expect("expire password");

    credentials
        .create_user(
            "must_change_user",
            &test_password(3),
            TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create must_change_user");
    credentials
        .set_must_change_password("must_change_user", true)
        .expect("require password change");

    credentials
        .create_service_account(
            "svc_user",
            TenantId::new(1),
            vec![Role::ReadOnly],
            vec![DatabaseId::DEFAULT],
        )
        .expect("create service account");

    for account in [
        "unknown_user",
        "inactive_user",
        "expired_user",
        "must_change_user",
        "svc_user",
    ] {
        let started = Instant::now();
        let err = auth_source
            .lookup_password(account, "127.0.0.1:54321")
            .await
            .expect_err("rejected lookup must fail");
        let elapsed = started.elapsed();
        assert!(
            matches!(err, PgWireError::InvalidPassword(ref u) if u == account),
            "expected InvalidPassword for the looked-up account, got {err:?}"
        );
        assert!(
            elapsed >= AUTH_FLOOR,
            "a rejected SCRAM lookup took {elapsed:?} < {AUTH_FLOOR:?}"
        );
    }
}
