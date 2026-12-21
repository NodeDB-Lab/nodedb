use super::*;
use std::time::Duration;

/// Observing the decommission watch must result in the process
/// `ShutdownWatch` being signalled — the bridge this module exists for.
#[tokio::test]
async fn decommission_signal_drives_process_shutdown_watch() {
    let registry = LoopRegistry::new();
    let shutdown = Arc::new(ShutdownWatch::new());
    let (decommission_tx, decommission_rx) = watch::channel(false);

    spawn_decommission_shutdown_bridge(&registry, &shutdown, decommission_rx);
    assert!(!shutdown.is_shutdown());

    decommission_tx
        .send(true)
        .expect("receiver still held by the bridge task");

    let mut shutdown_signal = shutdown.subscribe();
    tokio::time::timeout(Duration::from_secs(1), shutdown_signal.wait_cancelled())
        .await
        .expect("process shutdown watch must observe the decommission signal");
    assert!(shutdown.is_shutdown());
}

/// A normal shutdown (no decommission) must not hang the bridge task —
/// it observes `ShutdownWatch` cancellation and exits on its own.
#[tokio::test]
async fn ordinary_shutdown_cancels_bridge_without_decommission() {
    let registry = LoopRegistry::new();
    let shutdown = Arc::new(ShutdownWatch::new());
    let (_decommission_tx, decommission_rx) = watch::channel(false);

    spawn_decommission_shutdown_bridge(&registry, &shutdown, decommission_rx);

    shutdown.signal();
    let report = registry.shutdown_all(Duration::from_millis(200)).await;
    assert!(report.is_clean(), "{report}");
}
