use super::*;
use crate::control::cluster::test_one_node;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::types::TenantId;

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "show_migrations_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn row_count(results: &[DdlResult]) -> usize {
    match results {
        [DdlResult::Rows(shaped)] => shaped.rows.len(),
        _ => panic!("SHOW MIGRATIONS returns one row set"),
    }
}

/// A booted node's tracker is the one its migration executor reports
/// to, and SHOW MIGRATIONS lists what it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn show_migrations_lists_the_executors_migrations() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let identity = superuser();

    let empty = show_migrations(state, &identity).expect("SHOW MIGRATIONS on a booted node");
    assert_eq!(row_count(&empty), 0);

    let mut migration = nodedb_cluster::MigrationState::new(7, 1, 1, 1, 2, 500_000);
    migration.start_base_copy(10);
    state
        .migration_tracker
        .as_ref()
        .expect("wire_cluster_handle installs the tracker")
        .record(uuid::Uuid::new_v4(), &migration);

    let listed = show_migrations(state, &identity).expect("SHOW MIGRATIONS");
    assert_eq!(row_count(&listed), 1);
    cluster.shutdown().await;
}
