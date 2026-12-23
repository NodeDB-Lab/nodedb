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

/// `DROP DATABASE` and `CREATE DATABASE` of the source name commit between
/// the clone's first read of the source and its plan. The clone refuses with
/// a retryable error. It does not clone the new database at the clone point
/// and AS OF checks read from the old one.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clone_refuses_a_source_created_again_after_the_statement_started() {
    use std::time::Duration;

    use super::super::create::create_database;
    use super::super::drop::drop_database;
    use crate::fail_point::{FailAction, FailGuard};

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    create_database(&state, &su, "clone_src", false, &[])
        .await
        .expect("create the source");
    let catalog = state.credentials.catalog();
    let source_id = |catalog: &crate::control::security::catalog::SystemCatalog| {
        catalog
            .get_database_id_by_name("clone_src")
            .expect("read the catalog")
            .expect("the source exists")
    };
    let first_id = source_id(catalog);

    let _pause = FailGuard::install(
        "database::clone::before_batch",
        FailAction::Sleep(Duration::from_secs(2)),
    );
    let cloner = {
        let state = Arc::clone(&state);
        let su = su.clone();
        tokio::spawn(async move {
            clone_database(
                &state,
                &su,
                CloneDatabaseParams {
                    new_name: "clone_dst",
                    source_name: "clone_src",
                    as_of: &CloneAsOf::Latest,
                },
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop_database(&state, &su, "clone_src", false, false)
        .await
        .expect("drop the source");
    create_database(&state, &su, "clone_src", false, &[])
        .await
        .expect("create the source again");
    assert_ne!(
        source_id(catalog),
        first_id,
        "a new database holds the name"
    );
    assert!(!cloner.is_finished(), "both commits ran before the plan");

    let err = cloner
        .await
        .expect("clone task")
        .expect_err("the source changed");
    assert_eq!(err.sqlstate, "40001", "{err:?}");
    assert!(
        catalog
            .get_database_id_by_name("clone_dst")
            .expect("read the catalog")
            .is_none()
    );
    cluster.shutdown().await;
}
