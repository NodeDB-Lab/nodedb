use std::sync::Arc;

use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::server::shared::ddl::neutral::create_race_tests::{race_pair, run};
use crate::types::DatabaseId;

const CREATE: &str = "CREATE COLLECTION revived (id TEXT PRIMARY KEY, v INT)";
const CREATE_A: &str = "CREATE COLLECTION IF NOT EXISTS revived (id TEXT PRIMARY KEY, a INT)";
const CREATE_B: &str = "CREATE COLLECTION IF NOT EXISTS revived (id TEXT PRIMARY KEY, b INT)";

fn collection(state: &SharedState) -> StoredCollection {
    state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 1, "revived")
        .expect("read collection")
        .expect("the collection exists")
}

/// An UNDROP that commits first keeps its rows: the CREATE that read the
/// dropped row does not purge the restored one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_create_does_not_purge_a_collection_restored_since() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in [CREATE, "DROP COLLECTION revived"] {
        run(&state, statement).await.expect("setup");
    }
    let dropped = collection(&state);
    assert!(!dropped.is_active);

    let (undrop, create) = race_pair(
        &state,
        ("ann", "UNDROP COLLECTION revived"),
        ("ben", CREATE),
    )
    .await;

    let after = collection(&state);
    drop(state);
    cluster.shutdown().await;
    assert_eq!(undrop, Ok(()));
    let refused = create.expect_err("the name is live again");
    assert!(refused.starts_with("42P07"), "{refused}");
    assert!(after.is_active);
    assert_eq!(after.incarnation, dropped.incarnation);
}

/// Two creates replace one dropped collection. The first keeps its
/// definition, and the second skips.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_two_creates_over_a_dropped_collection_wins() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in [CREATE, "DROP COLLECTION revived"] {
        run(&state, statement).await.expect("setup");
    }

    let outcomes = race_pair(&state, ("ann", CREATE_A), ("ben", CREATE_B)).await;

    let after = collection(&state);
    drop(state);
    cluster.shutdown().await;
    assert_eq!(outcomes, (Ok(()), Ok(())));
    let (owner, column) = (after.owner.as_str(), after.fields[1].0.as_str());
    assert!(
        [("ann", "a"), ("ben", "b")].contains(&(owner, column)),
        "one create's owner with the other's columns: {owner} {column}"
    );
}
