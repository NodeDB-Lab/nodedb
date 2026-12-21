use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("drop.wal")).expect("open test wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let cat = state.credentials.catalog();
    cat.bootstrap_default_database().expect("bootstrap default");
    cat.put_database(&DatabaseDescriptor {
        id: DatabaseId::new(2),
        name: "existing_db".into(),
        status: DatabaseStatus::Active,
        created_at_lsn: 1,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    })
    .expect("put existing_db");
    (dir, state)
}

#[tokio::test]
async fn drop_database_gates_before_default_if_exists_or_3d000() {
    let (_dir, state) = test_state();
    let owner = AuthenticatedIdentity::new_regular(
        11,
        "owner2",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::DatabaseOwner(DatabaseId::new(2)), Role::ClusterAdmin],
        None,
        DatabaseSet::All,
    );

    for if_exists in [false, true] {
        let err_exist = drop_database(&state, &owner, "existing_db", if_exists, false)
            .await
            .expect_err("non-superuser denied");
        let err_miss = drop_database(&state, &owner, "missing_db", if_exists, false)
            .await
            .expect_err("non-superuser denied even with IF EXISTS");
        let err_default = drop_database(&state, &owner, "default", if_exists, false)
            .await
            .expect_err("non-superuser denied on default");
        assert_eq!(err_exist.sqlstate, "42501");
        assert_eq!(err_miss.sqlstate, "42501");
        assert_eq!(err_default.sqlstate, "42501");
        assert_eq!(
            err_exist.message.replace("existing_db", "X"),
            err_miss.message.replace("missing_db", "X")
        );
        assert_eq!(
            err_exist.message.replace("existing_db", "X"),
            err_default.message.replace("default", "X")
        );
    }

    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let su_miss = drop_database(&state, &su, "missing_db", false, false)
        .await
        .expect_err("superuser sees 3D000");
    assert_eq!(su_miss.sqlstate, "3D000");
    assert!(
        drop_database(&state, &su, "missing_db", true, false)
            .await
            .is_ok()
    );
    let su_default = drop_database(&state, &su, "default", false, false)
        .await
        .expect_err("superuser sees immutable default rejection");
    assert_eq!(su_default.sqlstate, "0A000");
}
