use std::sync::Arc;

use nodedb_cluster::{DescriptorId, DescriptorKind, DescriptorLease, DrainOwner};
use nodedb_types::Hlc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("leave.wal")).unwrap());
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    (SharedState::new(dispatcher, wal).unwrap(), dir)
}

/// A row stays while the left node still holds a lease or a drain, and
/// goes once neither remains.
#[tokio::test]
async fn row_stays_until_leases_and_drains_are_gone() {
    let (state, _dir) = state();
    let id = DescriptorId::new(0, 1, DescriptorKind::Collection, "orders");
    state
        .credentials
        .catalog()
        .enqueue_pending_leave_cleanup(7, 3)
        .unwrap();
    state.metadata_cache.write().unwrap().leases.insert(
        (id.clone(), 7),
        DescriptorLease {
            descriptor_id: id.clone(),
            version: 1,
            node_id: 7,
            expires_at: Hlc::new(1, 0),
        },
    );
    state
        .lease_drain
        .install_start(id.clone(), DrainOwner::Ddl, 1, Hlc::new(1, 0), 7);
    assert!(!cleanup_done(&state, 7));

    state.metadata_cache.write().unwrap().leases.clear();
    state.lease_drain.install_end(&id, &DrainOwner::Ddl);
    assert_eq!(drain_pending_leave_cleanups(&state).await.unwrap(), 0);
    assert!(
        state
            .credentials
            .catalog()
            .load_pending_leave_cleanups()
            .unwrap()
            .is_empty()
    );
}
