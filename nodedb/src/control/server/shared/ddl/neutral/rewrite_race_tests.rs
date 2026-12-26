// SPDX-License-Identifier: BUSL-1.1

//! Two different changes of one record that both read it before either
//! commits, outside a transaction.
//!
//! An entry carries the whole record. A change built from the early read
//! writes the other change away, and both statements report success. Each case
//! holds the DDL preparation lock until both statements wait for it, then
//! checks that both changes stay.

use std::sync::Arc;

use crate::control::catalog_entry::persist_collection::merge_collection_fields_replicated;
use crate::control::cluster::test_one_node::{OneNodeCluster, boot};
use crate::control::security::catalog::StoredCollection;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::create_race_tests::{race_pair, race_tasks, run, run_as, superuser};

/// Boot a cluster, run `setup`, then race `first` against `second`.
async fn changed(
    setup: &[&str],
    first: &'static str,
    second: &'static str,
) -> (OneNodeCluster, Arc<SharedState>) {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in setup {
        run(&state, statement).await.expect("setup");
    }
    let outcomes = race_pair(&state, ("ann", first), ("ben", second)).await;
    assert_eq!(outcomes, (Ok(()), Ok(())), "`{first}` and `{second}`");
    (cluster, state)
}

fn collection(state: &SharedState, name: &str) -> StoredCollection {
    state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 1, name)
        .expect("read collection")
        .expect("collection")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_changes_of_one_collection_both_stay() {
    let (cluster, state) = changed(
        &["CREATE COLLECTION rw_coll (id TEXT PRIMARY KEY, v INT)"],
        "ALTER COLLECTION rw_coll SET RETENTION = '30d'",
        "ALTER COLLECTION rw_coll SET LEGAL_HOLD = TRUE TAG 'litigation'",
    )
    .await;
    let row = collection(&state, "rw_coll");
    drop(state);
    cluster.shutdown().await;
    assert!(row.retention_period.is_some(), "the retention stays");
    assert_eq!(row.legal_holds.len(), 1, "the hold stays");
}

/// The registry the scheduler reads must hold both changes too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_changes_of_one_schedule_both_stay() {
    let (cluster, state) = changed(
        &["CREATE SCHEDULE rw_sched CRON '0 3 * * *' AS BEGIN RETURN 1; END"],
        "ALTER SCHEDULE rw_sched DISABLE",
        "ALTER SCHEDULE rw_sched SET CRON '0 0 * * *'",
    )
    .await;
    let stored = state
        .credentials
        .catalog()
        .get_schedule_in_database(DatabaseId::DEFAULT, 1, "rw_sched")
        .expect("read schedule")
        .expect("schedule");
    let live = state
        .schedule_registry
        .get(DatabaseId::DEFAULT, 1, "rw_sched")
        .expect("registered schedule");
    drop(state);
    cluster.shutdown().await;
    for def in [stored, live] {
        assert!(!def.enabled);
        assert_eq!(def.cron_expr, "0 0 * * *");
    }
}

/// The format is part of the definition, and the restart sets the counter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_changes_of_one_sequence_both_stay() {
    let (cluster, state) = changed(
        &["CREATE SEQUENCE rw_seq START 1 INCREMENT 1"],
        "ALTER SEQUENCE rw_seq RESTART WITH 50",
        "ALTER SEQUENCE rw_seq FORMAT 'INV-{SEQ:04}'",
    )
    .await;
    let live = state
        .sequence_registry
        .get_def(DatabaseId::DEFAULT.as_u64(), 1, "rw_seq")
        .expect("registered sequence");
    let counter = state
        .credentials
        .catalog()
        .get_sequence_state(DatabaseId::DEFAULT.as_u64(), 1, "rw_seq")
        .expect("read counter")
        .expect("counter");
    drop(state);
    cluster.shutdown().await;
    assert!(live.format_template.is_some(), "the format stays");
    assert_eq!(counter.current_value, 50, "the restart stays");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_changes_of_one_tenant_quota_both_stay() {
    let (cluster, state) = changed(
        &["CREATE TENANT rw_tenant ID 9"],
        "ALTER TENANT 9 SET QUOTA max_qps = 7",
        "ALTER TENANT 9 SET QUOTA max_vector_dim = 8",
    )
    .await;
    let quota = state
        .credentials
        .catalog()
        .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(9))
        .expect("read quota")
        .expect("quota");
    drop(state);
    cluster.shutdown().await;
    assert_eq!((quota.max_qps, quota.max_vector_dim), (7, 8));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_changes_of_one_database_quota_both_stay() {
    let (cluster, state) = changed(
        &["CREATE DATABASE rw_db"],
        "ALTER DATABASE rw_db SET QUOTA (max_qps = 10)",
        "ALTER DATABASE rw_db SET QUOTA (max_memory_bytes = 1000000)",
    )
    .await;
    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name("rw_db")
        .expect("read database")
        .expect("database");
    let quota = catalog
        .get_database_quota(db_id)
        .expect("read quota")
        .expect("quota");
    drop(state);
    cluster.shutdown().await;
    assert_eq!((quota.max_qps, quota.max_memory_bytes), (10, 1_000_000));
}

/// A background writer that merges inferred fields keeps an `ALTER` that
/// committed while it waited.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_field_merge_keeps_a_concurrent_alter() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    run(
        &state,
        "CREATE COLLECTION rw_bg (id TEXT PRIMARY KEY, v INT)",
    )
    .await
    .expect("setup");

    let (alter, merge) = (Arc::clone(&state), Arc::clone(&state));
    let (altered, merged) = race_tasks(
        &state,
        async move {
            run_as(
                &alter,
                &superuser(),
                "ALTER COLLECTION rw_bg SET RETENTION = '30d'",
            )
            .await
        },
        async move {
            merge_collection_fields_replicated(
                &merge,
                DatabaseId::DEFAULT,
                1,
                "rw_bg",
                None,
                &[("seen".to_string(), "TEXT".to_string())],
            )
            .await
            .map_err(|e| e.to_string())
        },
    )
    .await;

    let row = collection(&state, "rw_bg");
    drop(state);
    cluster.shutdown().await;
    assert_eq!(altered, Ok(()));
    assert_eq!(merged, Ok(true));
    assert!(row.retention_period.is_some(), "the retention stays");
    assert!(row.fields.iter().any(|(name, _)| name == "seen"));
}

/// A statement planned for the owner it read refuses once the collection has
/// another owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_planned_for_another_owner_refuses() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in [
        "CREATE USER rw_owner PASSWORD 'Race-secret-99x'",
        "CREATE COLLECTION rw_owned (id TEXT PRIMARY KEY, v INT)",
    ] {
        run(&state, statement).await.expect("setup");
    }

    let (moved, refused) = race_pair(
        &state,
        ("ann", "ALTER COLLECTION rw_owned OWNER TO rw_owner"),
        ("ben", "ALTER COLLECTION rw_owned SET RETENTION = '30d'"),
    )
    .await;

    let row = collection(&state, "rw_owned");
    drop(state);
    cluster.shutdown().await;
    assert_eq!(moved, Ok(()));
    let refused = refused.expect_err("the owner changed");
    assert!(refused.starts_with("40001"), "{refused}");
    assert_eq!(row.owner, "rw_owner");
    assert!(row.retention_period.is_none());
}
