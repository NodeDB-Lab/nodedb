use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::catalog::StoredCollection;
use nodedb_types::DatabaseId;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_deactivation_time_never_overwrites_concurrent_undrop() {
    let cluster = boot().await;
    let state = std::sync::Arc::clone(&cluster.state);
    let catalog = state.credentials.catalog();

    let mut coll = StoredCollection::new(1, "legacy_drop", "nodedb");
    coll.is_active = false;
    coll.deactivated_at_ns = 0;
    propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(coll)))
        .await
        .expect("seed dropped collection");

    let stale_snapshot = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "legacy_drop")
        .expect("read snapshot")
        .expect("collection exists");
    assert!(!stale_snapshot.is_active);
    assert_eq!(stale_snapshot.deactivated_at_ns, 0);

    // Concurrent UNDROP activates the collection before the sweeper adopts.
    let mut undropped = stale_snapshot.clone();
    undropped.is_active = true;
    propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(undropped)))
        .await
        .expect("undrop collection");

    // Stale sweeper proposal runs against Raft and must refuse harmlessly.
    adopt_deactivation_time(&state, &stale_snapshot, 123_456).await;

    let current = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "legacy_drop")
        .expect("read live collection")
        .expect("collection exists");
    assert!(
        current.is_active,
        "stale adopt_deactivation_time must not revert concurrent UNDROP"
    );
    assert_eq!(current.deactivated_at_ns, 0);

    // When still inactive with deactivated_at_ns == 0, sweep_once adopts a non-zero time.
    let mut drop_again = StoredCollection::new(1, "adopt_target", "nodedb");
    drop_again.is_active = false;
    drop_again.deactivated_at_ns = 0;
    propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(drop_again)))
        .await
        .expect("seed adopt_target");

    sweep_once(&state, Duration::from_secs(3600))
        .await
        .expect("sweep_once succeeds");
    let adopted = catalog
        .get_collection(DatabaseId::DEFAULT, 1, "adopt_target")
        .expect("read adopted")
        .expect("adopt_target exists");
    assert!(!adopted.is_active);
    assert_ne!(adopted.deactivated_at_ns, 0);

    cluster.shutdown().await;
}
