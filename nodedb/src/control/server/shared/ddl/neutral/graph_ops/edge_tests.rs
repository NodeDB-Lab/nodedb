use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("edge-authz.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

fn identity_with_roles(roles: Vec<Role>, superuser: bool) -> AuthenticatedIdentity {
    if superuser {
        AuthenticatedIdentity::new_internal_service(
            1,
            "root",
            TenantId::new(1),
            roles,
            true,
            None,
            DatabaseSet::All,
        )
    } else {
        AuthenticatedIdentity::new_regular(
            10,
            "user",
            TenantId::new(1),
            AuthMethod::Trust,
            roles,
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    }
}

#[test]
fn readonly_is_refused_and_writer_is_allowed_for_node_labels() {
    let (_dir, state) = test_state();
    let ro = identity_with_roles(vec![Role::ReadOnly], false);
    let err = authorize_node_label_write(&state, &ro, DatabaseId::DEFAULT)
        .expect_err("readonly must be refused");
    assert_eq!(err.sqlstate, "42501");

    let rw = identity_with_roles(vec![Role::ReadWrite], false);
    assert!(authorize_node_label_write(&state, &rw, DatabaseId::DEFAULT).is_ok());

    let su = identity_with_roles(Vec::new(), true);
    assert!(authorize_node_label_write(&state, &su, DatabaseId::DEFAULT).is_ok());
}
