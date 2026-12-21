use super::*;

/// Two restore points at one clock reading get two markers, so the
/// second never resolves on the first's passed marker.
#[test]
fn two_restore_points_never_share_a_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("point.wal")).expect("open wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
    state.hlc_clock.update(nodedb_types::Hlc::new(lead, 0));
    let first = point_watermark(&state);
    state.calvin.cuts.register(1);
    state.calvin.cuts.note_passed(1, first);
    let second = point_watermark(&state);
    assert_ne!(first, second, "two restore points share one marker");
    assert!(first >= lead && second.abs_diff(lead) < 1_000_000);
    assert_eq!(state.calvin.cuts.lagging(second), vec![1]);
    assert!(
        state.hlc_clock.now().wall_ns > second,
        "a later stamp lies at the point"
    );
}
