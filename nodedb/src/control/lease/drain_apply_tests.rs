use std::sync::Arc;

use nodedb_cluster::DescriptorKind;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

/// A single-node drain writes its row on start and deletes only its own
/// owner's row on end.
#[tokio::test]
async fn local_drain_rows_follow_start_and_end() {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("drain.wal")).unwrap());
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).unwrap();
    let id = DescriptorId::new(0, 1, DescriptorKind::Collection, "orders");
    let moving = DrainOwner::MoveTenant {
        tenant_id: 1,
        source_db_id: 0,
    };

    apply_drain_start(&state, &id, &DrainOwner::Ddl, 4, Hlc::new(9, 0), 1).unwrap();
    apply_drain_start(&state, &id, &moving, 5, Hlc::new(9, 0), 1).unwrap();
    apply_drain_ends(&state, &[(id.clone(), DrainOwner::Ddl)]).unwrap();

    let rows = state
        .credentials
        .catalog()
        .load_descriptor_drains()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].owner, moving);
    assert!(state.lease_drain.is_draining(&id, 5));
    assert!(
        state.lease_drain.is_draining(&id, 4),
        "the move owner still covers 4"
    );
}
