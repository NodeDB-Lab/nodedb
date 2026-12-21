use nodedb_cluster::ReserveRead;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::ErrorCode;
use crate::wal::WalManager;

/// A reserve-read with a spent budget is refused unsubmitted, a definite
/// refusal the coordinator keeps.
#[tokio::test]
async fn a_spent_budget_is_refused_before_the_reserve() {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).unwrap());
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).unwrap();

    let reply = RegistryReserveRead::new(state)
        .on_reserve_read(ReserveReadRequest {
            lock_key_bytes: Vec::new(),
            vshard: 0,
            owner_bytes: None,
            deadline_remaining_ms: 0,
            trace_id: [0u8; 16],
        })
        .await;
    let refusal = reply.error.expect("a spent budget is refused");
    assert!(
        matches!(
            crate::Error::from(refusal),
            crate::Error::DataPlane(ErrorCode::ExpiredBeforeExecution)
        ),
        "a spent budget must come back as ExpiredBeforeExecution"
    );
    assert!(reply.owner_bytes.is_none());
}
