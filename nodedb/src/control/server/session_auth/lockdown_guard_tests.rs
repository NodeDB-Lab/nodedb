use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn regular() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        9,
        "alice",
        TenantId::new(3),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn a_regular_user_is_refused_only_while_the_lockdown_is_on() {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    assert!(check_lockdown(&state, &regular(), "127.0.0.1:1").is_ok());

    state.emergency.lockdown("security incident");
    let refused = check_lockdown(&state, &regular(), "127.0.0.1:1")
        .expect_err("a lockdown refuses a regular user");
    assert!(
        refused.to_string().contains("security incident"),
        "{refused}"
    );

    state.emergency.unlock();
    assert!(check_lockdown(&state, &regular(), "127.0.0.1:1").is_ok());
}
