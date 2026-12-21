use std::sync::Arc;

use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

fn shared_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

/// A record appended with no fsync behind it sits below the clone point.
/// A cut taken after the clone point still resolves at or above it, so
/// a read inside a later transaction never predates the clone.
#[tokio::test]
async fn a_cut_after_the_clone_point_reaches_it_past_an_unsynced_append() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    state
        .wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"unsynced",
        )
        .expect("append");
    let raw_frontier = state.wal.next_lsn();
    let cut = state.wal.ordinal_clock().next_ordinal();
    assert!(
        state.ordinal_to_lsn(cut).expect("cut lsn") < raw_frontier,
        "an unsynced record sits past every anchor"
    );

    let clone_point = anchored_clone_point(&state).await.expect("clone point");
    assert_eq!(clone_point, raw_frontier);
    let later_cut = state.wal.ordinal_clock().next_ordinal();
    assert!(
        state.ordinal_to_lsn(later_cut).expect("cut lsn") >= clone_point,
        "a cut after the clone point resolves at or above it"
    );
}
