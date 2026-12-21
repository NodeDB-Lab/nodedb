use super::*;
use crate::control::security::catalog::StoredCollection;

/// A killed connection drops the statement future, and the holds with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_holds_ends_the_move_drain() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let source = DatabaseId::new(70);
    let mut orders = StoredCollection::stamped_for_test(5, "orders", "mover");
    orders.database_id = source;
    state
        .credentials
        .catalog()
        .put_collection(source, &orders)
        .expect("seed the source collection");
    let id = move_source_descriptor(source.as_u64(), 5, "orders");

    let holds = run(state, TenantId::new(5), source, Duration::from_secs(5))
        .await
        .expect("an unleased collection drains at once");
    assert!(state.lease_drain.is_draining(&id, 1));

    drop(holds);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while state.lease_drain.is_draining(&id, 1) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a dropped statement left its drain in force"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.shutdown().await;
}
