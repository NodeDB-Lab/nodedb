use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

#[tokio::test]
async fn clone_database_closes_existence_oracle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("clone.wal")).expect("open test wal"),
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

    let owner = AuthenticatedIdentity::new_regular(
        14,
        "owner2",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::DatabaseOwner(DatabaseId::new(2)), Role::ClusterAdmin],
        None,
        DatabaseSet::All,
    );

    let e_exist = clone_database(
        &state,
        &owner,
        CloneDatabaseParams {
            new_name: "c1",
            source_name: "existing_db",
            as_of: &CloneAsOf::Latest,
        },
    )
    .await
    .expect_err("non-superuser denied");
    let e_miss = clone_database(
        &state,
        &owner,
        CloneDatabaseParams {
            new_name: "c1",
            source_name: "missing_db",
            as_of: &CloneAsOf::Latest,
        },
    )
    .await
    .expect_err("non-superuser denied");
    assert_eq!(e_exist.sqlstate, "42501");
    assert_eq!(e_miss.sqlstate, "42501");
    assert_eq!(e_exist.message, e_miss.message);

    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let su_miss = clone_database(
        &state,
        &su,
        CloneDatabaseParams {
            new_name: "c1",
            source_name: "missing_db",
            as_of: &CloneAsOf::Latest,
        },
    )
    .await
    .expect_err("superuser sees 42P01");
    assert_eq!(su_miss.sqlstate, "42P01");
}
