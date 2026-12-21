use super::*;

#[test]
fn two_backup_watermarks_differ_and_stay_wall_times_while_the_clock_leads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("cut.wal")).expect("open wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
    state.hlc_clock.update(Hlc::new(lead, 0));
    let first = backup_watermark(&state);
    let second = backup_watermark(&state);
    assert_ne!(first, second, "two backups share one watermark");
    assert!(first.abs_diff(lead) < 1_000_000 && second.abs_diff(lead) < 1_000_000);
}
