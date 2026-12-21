use std::sync::Arc;
use std::time::Duration;

use super::*;

/// A handle that assigns every proposal log index 5.
struct AtFive;

impl MetadataRaftHandle for AtFive {
    fn propose_async<'a>(
        &'a self,
        _bytes: Vec<u8>,
    ) -> crate::control::metadata_proposer::ProposeFuture<'a> {
        Box::pin(async { Ok::<u64, Error>(5) })
    }
}

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("propose.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, dir)
}

fn ddl() -> MetadataEntry {
    MetadataEntry::CatalogDdl {
        payload: Vec::new(),
    }
}

/// An apply that lands after a 1 s quiet gap, inside a 2 s deadline,
/// answers the log index.
#[tokio::test]
async fn a_slow_apply_inside_the_deadline_succeeds() {
    const TOKEN: u64 = 77;
    let (state, _dir) = test_state();
    let applier = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            state
                .metadata_ddl
                .applied_token
                .store(TOKEN, Ordering::Release);
            state.applied_index_watcher(METADATA_GROUP_ID).bump(5);
        })
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    let applied = propose_prepared(&state, &AtFive, TOKEN, ddl(), deadline).await;
    applier.await.expect("join applier");
    assert_eq!(applied.expect("the entry applied"), 5);
}

/// An entry that never applies ends at the deadline as `DeadlineExceeded`,
/// never as a config error: it was proposed, so its outcome is unknown.
#[tokio::test]
async fn an_entry_that_never_applies_ends_at_the_deadline() {
    let (state, _dir) = test_state();
    let budget = Duration::from_millis(300);
    let started = Instant::now();
    let result = propose_prepared(&state, &AtFive, 1, ddl(), started + budget).await;
    assert!(
        matches!(result, Err(Error::DeadlineExceeded { .. })),
        "{result:?}"
    );
    assert!(started.elapsed() >= budget);
}

/// An entry whose apply skipped it under another lease owner is
/// superseded, not a success.
#[tokio::test]
async fn a_superseded_token_is_a_typed_refusal() {
    let (state, _dir) = test_state();
    state.metadata_ddl.applied_token.store(9, Ordering::Release);
    state.applied_index_watcher(METADATA_GROUP_ID).bump(5);
    let deadline = Instant::now() + Duration::from_secs(2);
    let result = propose_prepared(&state, &AtFive, 1, ddl(), deadline).await;
    assert!(
        matches!(result, Err(Error::MetadataDdlSuperseded { log_index: 5 })),
        "{result:?}"
    );
}

/// A one-node cluster stamps a create, commits it through its metadata
/// group, and applies it before the propose returns: the row holds its
/// first descriptor version and a non-zero incarnation.
#[tokio::test(flavor = "multi_thread")]
async fn a_one_node_cluster_stamps_and_applies_through_its_metadata_group() {
    let cluster = crate::control::cluster::test_one_node::boot().await;

    let outcome = propose_catalog_entry_async(&cluster.state, &orders())
        .await
        .expect("propose");
    assert!(
        outcome.is_replicated(),
        "a one-node cluster buffered the propose instead of replicating it"
    );
    assert_orders_applied(&cluster.state);
    cluster.shutdown().await;
}

fn orders() -> CatalogEntry {
    use crate::control::security::catalog::StoredCollection;
    CatalogEntry::PutCollection(Box::new(StoredCollection::new(7, "orders", "admin")))
}

/// The create of [`orders`] landed with its first descriptor version and a
/// non-zero incarnation.
fn assert_orders_applied(state: &SharedState) {
    use nodedb_types::{DatabaseId, Hlc};
    let row = state
        .credentials
        .catalog()
        .get_committed_collection(DatabaseId::DEFAULT, 7, "orders")
        .expect("read")
        .expect("the propose applied the row");
    assert_eq!(row.descriptor_version, 1);
    assert_ne!(row.incarnation, Hlc::ZERO);
    assert_ne!(row.modification_hlc, Hlc::ZERO);
}
