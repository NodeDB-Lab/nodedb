use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::control::shutdown::{ShutdownPhase, ShutdownWatch};

#[tokio::test]
async fn canonical_shutdown_waits_for_critical_listener_drain() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, _) = ShutdownBus::new(watch);
    let guard = bus.register_critical_task(ShutdownPhase::DrainingListeners, "signal-test");
    let mut handle = bus.handle();
    let sequencer = bus.initiate();

    let mut completion = tokio::spawn(async move {
        await_canonical_shutdown(&mut handle, sequencer).await;
    });

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut completion)
            .await
            .is_err()
    );
    guard.report_drained();
    tokio::time::timeout(Duration::from_secs(1), completion)
        .await
        .expect("first-signal shutdown must finish after the critical drain")
        .expect("shutdown waiter must not panic");
}
