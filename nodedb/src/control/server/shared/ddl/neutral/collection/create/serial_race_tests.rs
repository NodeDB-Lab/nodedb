use std::sync::Arc;

use crate::control::cluster::test_one_node::boot;
use crate::control::server::shared::ddl::neutral::create_race_tests::{race_pair, run};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// Another session's sequence commits first. The statement that needs its
/// name refuses and leaves it as it was.
async fn a_taken_sequence_name_refuses(
    setup: &[&str],
    sequence: &'static str,
    create_sequence: &'static str,
    statement: &'static str,
) -> Arc<SharedState> {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for sql in setup {
        run(&state, sql).await.expect("setup");
    }

    let (created, refused) = race_pair(&state, ("ann", create_sequence), ("ben", statement)).await;

    let stored = state
        .credentials
        .catalog()
        .get_sequence(DatabaseId::DEFAULT.as_u64(), 1, sequence)
        .expect("read sequence")
        .expect("the sequence stays");
    cluster.shutdown().await;
    assert_eq!(created, Ok(()));
    let refused = refused.expect_err("the name is taken");
    assert!(refused.starts_with("42P07"), "{refused}");
    assert_eq!(stored.start_value, 1000);
    assert_eq!(stored.owned_by_collection, None);
    state
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_create_refuses_a_sequence_name_taken_meanwhile() {
    let state = a_taken_sequence_name_refuses(
        &[],
        "sr_id_seq",
        "CREATE SEQUENCE sr_id_seq START 1000",
        "CREATE TABLE sr (id SERIAL PRIMARY KEY, v INT)",
    )
    .await;
    let collection = state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 1, "sr")
        .expect("read collection");
    assert!(collection.is_none(), "the refused create leaves nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_column_refuses_a_sequence_name_taken_meanwhile() {
    let state = a_taken_sequence_name_refuses(
        &["CREATE COLLECTION sa (id TEXT PRIMARY KEY, v INT)"],
        "sa_n_seq",
        "CREATE SEQUENCE sa_n_seq START 1000",
        "ALTER COLLECTION sa ADD COLUMN n SERIAL",
    )
    .await;
    let collection = state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 1, "sa")
        .expect("read collection")
        .expect("collection");
    assert!(collection.fields.iter().all(|(name, _)| name != "n"));
}
