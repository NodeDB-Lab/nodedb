use super::*;

/// A lagging mirror keeps a full hold of history below its cap.
#[test]
fn a_mirror_floor_stays_a_hold_below_its_cap() {
    assert_eq!(mirror_floor(10_000, 1_000), 9_000);
    assert_eq!(mirror_floor(500, 1_000), 0, "a floor is never negative");
    assert_eq!(mirror_floor(0, 1_000), 0, "no applied cut purges nothing");
}

#[test]
fn the_horizon_is_the_lower_bound() {
    let open = horizon_of(500, 10_000, 1_000);
    assert_eq!(open.horizon, 500, "an open snapshot holds the horizon");
    let idle = horizon_of(10_000, 10_000, 1_000);
    assert_eq!(idle.horizon, 9_000, "the commit window holds it otherwise");
    assert_eq!(horizon_of(5, i64::MIN + 3, 10).horizon, i64::MIN);
}

/// With no snapshot open, the horizon stays a full window below the
/// clock: a statement cap taken now is above it.
#[tokio::test]
async fn an_idle_node_keeps_the_horizon_a_window_below_the_clock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let before = nodedb_types::wall_now_ns_i64();
    let computed = cleanup_horizon(&state).await.expect("horizon");
    let window = i64::try_from(snapshot_max_hold(&state).as_nanos()).expect("window");
    assert!(computed.closed >= before);
    assert_eq!(computed.horizon, computed.closed - window);

    let guard = state.read_cut.snapshots.register(before - window - 5);
    let held = cleanup_horizon(&state).await.expect("horizon");
    assert_eq!(
        held.horizon,
        before - window - 5,
        "an open snapshot holds it"
    );
    drop(guard);
}
