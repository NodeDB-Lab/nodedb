use super::*;

#[tokio::test]
async fn max_wal_replay_failure_initiates_shutdown_without_advancing_watermark() {
    let dir = tempfile::tempdir().unwrap();
    let (_wal, watermark_store, shared_state, _trigger_dlq, _cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    watermark_store.save(0, Lsn::new(10)).unwrap();
    let (shutdown_bus, _) =
        crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared_state.shutdown));

    fail_stop_wal_catchup(
        0,
        "replay unavailable".to_owned(),
        "WAL catchup replay kept failing",
        10,
        Lsn::new(10),
        &shared_state,
        &shutdown_bus,
    )
    .await;

    assert!(shared_state.shutdown.is_shutdown());
    assert_eq!(watermark_store.load(0).unwrap(), Lsn::new(10));
}

/// A truncated-away suffix is routed past the retry loop: it is not
/// transient, and continuing would advance the watermark past events that
/// were never dispatched.
#[test]
fn truncated_suffix_is_recognised_as_unrecoverable() {
    assert!(is_retained_floor_violation(&crate::Error::Wal(
        nodedb_wal::WalError::ReplayBelowRetainedFloor {
            from_lsn: 10,
            retained_floor_lsn: 4096,
            earliest_segment: "wal-00000000000000004096.seg".to_string(),
        }
    )));
    assert!(!is_retained_floor_violation(&crate::Error::Wal(
        nodedb_wal::WalError::Sealed
    )));
}
