use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::Role;
use crate::types::TenantId;
use crate::wal::WalManager;

/// The kill normally closes such a socket first. This holds with no kill,
/// so a statement that passes the kill check still cannot act as the new user.
#[test]
fn a_recreated_name_does_not_match_the_bound_user_id() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("t.wal")).expect("wal"));
    let (dispatcher, _) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let create = || {
        state
            .credentials
            .create_user("reborn", "pw", TenantId::new(1), vec![Role::ReadOnly])
            .expect("create user")
    };
    let first_id = create();
    assert!(bound_password_identity(&state, "reborn", Some(first_id)).is_some());

    state.credentials.drop_user("reborn").expect("drop user");
    assert!(bound_password_identity(&state, "reborn", Some(first_id)).is_none());

    let second_id = create();
    assert_ne!(first_id, second_id);
    assert!(bound_password_identity(&state, "reborn", Some(first_id)).is_none());
    assert!(bound_password_identity(&state, "reborn", Some(second_id)).is_some());
    assert!(bound_password_identity(&state, "reborn", None).is_none());
}
