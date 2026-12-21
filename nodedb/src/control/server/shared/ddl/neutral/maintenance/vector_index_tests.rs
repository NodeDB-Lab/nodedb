use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Permission, Role};
use crate::control::security::permission::collection_target;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("vector-idx-authz.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (dir, state)
}

#[test]
fn show_vector_index_requires_collection_read_permission() {
    let (_dir, state) = test_state();
    let tenant = TenantId::new(1);
    let stranger = AuthenticatedIdentity::new_regular(
        10,
        "stranger",
        tenant,
        AuthMethod::Trust,
        vec![Role::Custom("nobody".into())],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );

    let err = authorize_vector_index_read(&state, &stranger, DatabaseId::DEFAULT, "vecs")
        .expect_err("ungranted caller must be refused");
    assert_eq!(err.sqlstate, "42501");

    state
        .permissions
        .grant(
            &collection_target(DatabaseId::DEFAULT, tenant, "vecs"),
            "user:stranger",
            Permission::Read,
            "admin",
            None,
        )
        .expect("grant select");
    assert!(authorize_vector_index_read(&state, &stranger, DatabaseId::DEFAULT, "vecs").is_ok());

    let reader = AuthenticatedIdentity::new_regular(
        11,
        "reader",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadOnly],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    assert!(authorize_vector_index_read(&state, &reader, DatabaseId::DEFAULT, "vecs").is_ok());
}
