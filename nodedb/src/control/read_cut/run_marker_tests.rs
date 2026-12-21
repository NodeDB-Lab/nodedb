use super::*;

#[test]
fn every_node_must_answer_the_same_cut() {
    assert_eq!(agreed_cut([(1, Some(5)), (2, Some(5))]).unwrap(), 5);
    assert!(agreed_cut([(1, Some(5)), (2, Some(6))]).is_err());
    assert!(agreed_cut([(1, Some(5)), (2, None)]).is_err());
    assert!(agreed_cut(Vec::new()).is_err());
}

#[test]
fn two_markers_differ_and_stay_wall_times_while_the_clock_leads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("marker.wal")).expect("open wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    // A clock ahead of the wall repeats its wall time and advances only
    // its logical counter.
    let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
    state.hlc_clock.update(nodedb_types::Hlc::new(lead, 0));
    let first = new_cut_marker(&state);
    let second = new_cut_marker(&state);
    assert_ne!(first, second, "two markers share one value");
    for marker in [first, second] {
        assert!(
            marker.abs_diff(lead) < 1_000_000,
            "marker {marker} is not a wall time near {lead}"
        );
    }
}
