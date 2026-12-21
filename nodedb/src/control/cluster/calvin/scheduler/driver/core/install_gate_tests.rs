use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

/// A snapshot install that replaced the vShard's base retires the
/// scheduler started before it.
#[test]
fn an_installed_base_retires_the_older_scheduler() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("gate.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let vshard_id = 0;
    let gate = InstallGate::new(&state, vshard_id);
    assert!(!gate.is_retired(&state, vshard_id));

    state
        .calvin
        .bases
        .record_snapshot(state.credentials.catalog(), &[vshard_id], 9)
        .expect("record the installed base");
    assert!(gate.is_retired(&state, vshard_id));
}
