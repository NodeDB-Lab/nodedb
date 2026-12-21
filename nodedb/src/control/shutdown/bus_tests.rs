use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn initiate_is_idempotent() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, mut handle) = ShutdownBus::new(Arc::clone(&watch));
    bus.initiate();
    bus.initiate(); // second call must not panic or double-advance
    handle.await_phase(ShutdownPhase::Closed).await;
    assert_eq!(bus.current_phase(), ShutdownPhase::Closed);
}

#[tokio::test]
async fn flat_watch_signaled_on_initiate() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, _) = ShutdownBus::new(Arc::clone(&watch));
    assert!(!watch.is_shutdown());
    bus.initiate();
    // Give the spawned task a tick to run.
    tokio::task::yield_now().await;
    assert!(watch.is_shutdown());
}

#[tokio::test]
async fn registered_task_receives_drain_signal() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, mut global_handle) = ShutdownBus::new(Arc::clone(&watch));

    let drained = Arc::new(AtomicBool::new(false));
    let drained_c = Arc::clone(&drained);

    let mut guard = bus.register_task(ShutdownPhase::DrainingListeners, "test_task", None);
    tokio::spawn(async move {
        guard.await_signal().await;
        drained_c.store(true, Ordering::SeqCst);
        guard.report_drained();
    });

    bus.initiate();
    global_handle.await_phase(ShutdownPhase::Closed).await;
    assert!(drained.load(Ordering::SeqCst), "task did not drain");
}

#[tokio::test]
async fn connection_listener_drain_barrier_blocks_later_phases_until_drained() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, mut handle) = ShutdownBus::new(Arc::clone(&watch));
    // Connection-owning listeners (pgwire, HTTP, ILP, RESP) can exceed
    // the normal 500ms task budget while they finish their own drain.
    let guard = bus.register_critical_task(
        ShutdownPhase::DrainingListeners,
        "connection_listener_drain_barrier",
    );

    bus.initiate();
    handle.await_phase(ShutdownPhase::DrainingListeners).await;
    tokio::time::sleep(PHASE_BUDGET + Duration::from_millis(50)).await;

    assert_eq!(bus.current_phase(), ShutdownPhase::DrainingListeners);
    assert!(
        tokio::time::timeout(
            Duration::from_millis(50),
            handle.await_phase(ShutdownPhase::DrainingDataPlane),
        )
        .await
        .is_err(),
        "an over-budget listener drain must block Data-Plane shutdown"
    );

    guard.report_drained();
    handle.await_phase(ShutdownPhase::Closed).await;
    assert_eq!(bus.current_phase(), ShutdownPhase::Closed);
}

#[tokio::test]
async fn offender_aborted_after_budget() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, mut handle) = ShutdownBus::new(Arc::clone(&watch));

    // Register a task that NEVER calls report_drained and never runs.
    let _guard = bus.register_task(ShutdownPhase::DrainingListeners, "offender_task", None);
    // Don't spawn anything — the guard is held in the test, report_drained is never called.
    // The DrainGuard drop will log a warning; the phase budget will expire and advance.

    let start = tokio::time::Instant::now();
    bus.initiate();
    handle.await_phase(ShutdownPhase::Closed).await;

    // Should complete within ~600ms (budget 500ms + some overhead for 7 phases,
    // but DrainingListeners is the first non-Running phase and the guard is dropped
    // which triggers the warning path, but does NOT mark as drained. The budget
    // timer fires after 500ms and aborts).
    let elapsed = start.elapsed();
    // 7 phases × 500ms = 3.5s max. We just verify it terminates.
    assert!(
        elapsed < Duration::from_secs(10),
        "shutdown did not terminate: {elapsed:?}"
    );
}

#[tokio::test]
async fn await_phase_returns_immediately_if_already_past() {
    let watch = Arc::new(ShutdownWatch::new());
    let (bus, _) = ShutdownBus::new(Arc::clone(&watch));
    bus.initiate();

    let mut handle = bus.handle();
    // Wait for Closed, then check that a subsequent await_phase(Running)
    // returns immediately.
    handle.await_phase(ShutdownPhase::Closed).await;

    let mut handle2 = bus.handle();
    tokio::time::timeout(
        Duration::from_millis(10),
        handle2.await_phase(ShutdownPhase::Running),
    )
    .await
    .expect("await_phase(Running) should be immediate when already Closed");
}
