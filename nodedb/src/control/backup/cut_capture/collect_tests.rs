use super::*;

#[test]
fn two_captures_at_one_wall_time_get_two_ids() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("capture.wal"))
            .expect("open wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
    state.hlc_clock.update(nodedb_types::Hlc::new(lead, 0));
    let first = capture_request_id(&state, state.hlc_clock.now().wall_ns);
    let second = capture_request_id(&state, state.hlc_clock.now().wall_ns);
    assert_ne!(first, second, "two backups share one capture id");
}
