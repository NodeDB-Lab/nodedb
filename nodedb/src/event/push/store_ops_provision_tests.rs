use super::*;
use crate::control::cluster::test_one_node::boot;

/// A second provisioning that raced the first keeps the stream the first
/// created: its group reads that incarnation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_provisioning_keeps_the_stream() {
    let cluster = boot().await;
    let state = &cluster.state;
    let database_id = DatabaseId::DEFAULT;
    ensure_push_outbox_stream(state, database_id, TenantId::new(1))
        .await
        .expect("provision");
    let stream = || {
        state
            .credentials
            .catalog()
            .get_change_stream(database_id, 1, PUSH_OUTBOX_STREAM)
            .expect("read stream")
            .expect("stream")
    };
    let first = stream();

    // The entry a second node built before it saw the first one.
    let mut stale = first.clone();
    stale.owner = "stale".to_string();
    put_if_missing(
        state,
        CatalogEntry::PutChangeStream(Box::new(stale)),
        |catalog| {
            Ok(catalog
                .get_change_stream(database_id, 1, PUSH_OUTBOX_STREAM)?
                .is_some())
        },
    )
    .await
    .expect("skip");

    let after = stream();
    cluster.shutdown().await;
    assert_eq!(after.owner, "system");
    assert_eq!(after.modification_hlc, first.modification_hlc);
}
