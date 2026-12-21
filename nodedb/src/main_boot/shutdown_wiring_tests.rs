use std::sync::Arc;
use std::time::Duration;

use nodedb::control::shutdown::{LoopHandle, ShutdownPhase};

use super::*;

#[tokio::test]
async fn direct_bus_initiation_waits_for_strict_no_abort_loop() {
    let shutdown = Arc::new(ShutdownWatch::new());
    let loop_registry = Arc::new(LoopRegistry::new());
    let (shutdown_bus, mut shutdown_handle) = ShutdownBus::new(Arc::clone(&shutdown));
    let supervisors = spawn_loop_registry_shutdown_supervisors(
        Arc::clone(&loop_registry),
        Arc::clone(&shutdown),
        Duration::from_millis(20),
        &shutdown_bus,
    );

    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let held_loop = tokio::spawn(async move {
        let _ = release_rx.await;
    });
    loop_registry
        .register(
            "test::held_no_abort",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::AsyncNoAbort(held_loop),
        )
        .expect("late registration before shutdown must be included");
    assert_eq!(
        loop_registry.live_count(),
        1,
        "supervisor must not self-register"
    );

    let sequencer = shutdown_bus.initiate();
    shutdown_handle
        .await_phase(ShutdownPhase::DrainingEventPlane)
        .await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        shutdown_bus.current_phase(),
        ShutdownPhase::DrainingEventPlane,
        "strict no-abort loop must block later shutdown phases"
    );

    release_tx.send(()).expect("release held loop");
    shutdown_handle.await_phase(ShutdownPhase::Closed).await;
    sequencer.await.expect("shutdown sequencer");
    for supervisor in supervisors {
        supervisor.await.expect("loop registry supervisor");
    }
}
