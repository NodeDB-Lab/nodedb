use std::sync::Arc;

use nodedb_types::error::ErrorCode;

use super::*;
use crate::control::cluster::test_one_node;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::types::TenantId;

fn admin() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "create_database_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

/// CREATE DATABASE of a name already taken is `duplicate_database`
/// (`42P04`) with the already-exists code, never an internal error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn creating_an_existing_database_is_a_duplicate_database() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let identity = admin();
    create_database(state, &identity, "orders", false, &[])
        .await
        .expect("first create succeeds");

    let err = create_database(state, &identity, "orders", false, &[])
        .await
        .expect_err("a second create of the same name is refused");
    assert_eq!(err.sqlstate, "42P04", "{err:?}");
    assert_eq!(err.code, ErrorCode::ALREADY_EXISTS);

    let existing = create_database(state, &identity, "orders", true, &[])
        .await
        .expect("IF NOT EXISTS on an existing name succeeds");
    assert_eq!(existing.len(), 1);
    cluster.shutdown().await;
}

/// Concurrent creates of one name commit one database: every other
/// create is refused with 42P04, and the catalog lists the name once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_creates_of_one_name_commit_one_database() {
    let cluster = test_one_node::boot().await;
    let mut creates = Vec::new();
    for _ in 0..8 {
        let state = std::sync::Arc::clone(&cluster.state);
        creates.push(tokio::spawn(async move {
            create_database(&state, &admin(), "dup", false, &[]).await
        }));
    }
    let mut created = 0;
    for create in creates {
        match create.await.expect("create task") {
            Ok(_) => created += 1,
            Err(err) => assert_eq!(err.sqlstate, "42P04", "{err:?}"),
        }
    }
    assert_eq!(created, 1);
    let named = cluster
        .state
        .credentials
        .catalog()
        .list_databases()
        .expect("list databases")
        .into_iter()
        .filter(|descriptor| descriptor.name == "dup")
        .count();
    assert_eq!(named, 1);
    cluster.shutdown().await;
}

/// Every CREATE persists the hwm before it returns, so the id survives a
/// restart that happens right after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_persists_the_hwm_of_every_issued_id() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let identity = admin();
    let catalog = state.credentials.catalog();
    for name in ["a", "b"] {
        create_database(state, &identity, name, false, &[])
            .await
            .expect("create");
        let id = catalog
            .get_database_id_by_name(name)
            .expect("lookup")
            .expect("created");
        assert_eq!(catalog.get_database_hwm().expect("hwm"), id.as_u64());
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_create_database_same_name_serializes_without_wasting_ids() {
    let cluster = test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let state_a = Arc::clone(&state);
    let state_b = Arc::clone(&state);
    let id_a = admin();
    let id_b = admin();

    let (res_a, res_b) = tokio::join!(
        create_database(&state_a, &id_a, "billing", false, &[]),
        create_database(&state_b, &id_b, "billing", false, &[]),
    );

    let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_count, 1, "exactly one wins: {res_a:?} / {res_b:?}");
    let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
    assert_eq!(err.sqlstate, "42P04");

    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name("billing")
        .expect("lookup")
        .expect("created");
    assert_eq!(
        catalog.get_database_hwm().expect("hwm"),
        db_id.as_u64(),
        "losing concurrent CREATE DATABASE must not leak a database id"
    );
    cluster.shutdown().await;
}
