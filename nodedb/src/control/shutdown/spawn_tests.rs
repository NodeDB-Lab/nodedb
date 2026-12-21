use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[tokio::test]
async fn spawn_loop_registers_and_runs() {
    let registry = LoopRegistry::new();
    let watch = Arc::new(ShutdownWatch::new());
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_c = Arc::clone(&counter);

    spawn_loop(
        &registry,
        &watch,
        "test_loop",
        ShutdownPhase::DrainingEventPlane,
        |mut rx| async move {
            loop {
                tokio::select! {
                    _ = rx.wait_cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(5)) => {
                        counter_c.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        },
    );

    // Let it tick a few times.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(registry.live_count(), 1);
    assert!(counter.load(Ordering::Relaxed) >= 1);

    watch.signal();
    let report = registry.shutdown_all(Duration::from_millis(100)).await;
    assert!(report.is_clean(), "{report}");
    assert_eq!(report.exited_clean, vec!["test_loop"]);
}

#[tokio::test]
async fn spawn_loop_body_receives_signal() {
    let registry = LoopRegistry::new();
    let watch = Arc::new(ShutdownWatch::new());

    spawn_loop(
        &registry,
        &watch,
        "wait_only",
        ShutdownPhase::DrainingEventPlane,
        |mut rx| async move {
            rx.wait_cancelled().await;
        },
    );

    watch.signal();
    let report = registry.shutdown_all(Duration::from_millis(50)).await;
    assert!(report.is_clean());
}

#[tokio::test]
async fn spawn_blocking_loop_runs_on_blocking_thread() {
    let registry = LoopRegistry::new();
    let watch = Arc::new(ShutdownWatch::new());
    let done = Arc::new(AtomicUsize::new(0));
    let done_c = Arc::clone(&done);

    spawn_blocking_loop(
        &registry,
        &watch,
        "blocker",
        ShutdownPhase::DrainingEventPlane,
        move |rx| {
            // Poll is_cancelled() periodically — this is the
            // correct idiom for a blocking thread that wants
            // to observe shutdown without blocking on async.
            while !rx.is_cancelled() {
                std::thread::sleep(Duration::from_millis(2));
            }
            done_c.store(1, Ordering::SeqCst);
        },
    );

    tokio::time::sleep(Duration::from_millis(10)).await;
    watch.signal();
    let report = registry.shutdown_all(Duration::from_millis(200)).await;
    assert!(report.is_clean(), "{report}");
    assert_eq!(done.load(Ordering::SeqCst), 1);
}
