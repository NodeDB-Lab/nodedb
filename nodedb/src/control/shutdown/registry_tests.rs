use super::super::{ShutdownPhase, ShutdownWatch};
use super::*;
use std::sync::Arc;

/// Phase used by tests that do not care which phase joins the loop.
const PHASE: ShutdownPhase = ShutdownPhase::DrainingEventPlane;

#[tokio::test]
async fn clean_exit_all_handles_finish() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();

    for name in ["a", "b", "c"] {
        let mut rx = watch.subscribe();
        let handle = tokio::spawn(async move {
            rx.wait_cancelled().await;
        });
        registry
            .register(name, PHASE, LoopHandle::Async(handle))
            .expect("register");
    }

    assert_eq!(registry.live_count(), 3);
    watch.signal();

    let report = registry.shutdown_all(Duration::from_millis(200)).await;
    assert!(report.is_clean(), "{report}");
    assert_eq!(report.exited_clean.len(), 3);
    assert!(report.total < Duration::from_millis(150));
}

#[tokio::test]
async fn laggard_detected_and_aborted() {
    let registry = LoopRegistry::new();
    let handle = tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    registry
        .register("sleepy", PHASE, LoopHandle::Async(handle))
        .expect("register");

    let report = registry.shutdown_all(Duration::from_millis(50)).await;
    assert!(!report.is_clean());
    assert_eq!(report.laggards.len(), 1);
    assert_eq!(report.laggards[0].name, "sleepy");
    assert!(report.laggards[0].aborted);
}

#[tokio::test]
async fn register_after_close_rejected() {
    let registry = LoopRegistry::new();
    let _ = registry.shutdown_all(Duration::from_millis(10)).await;

    let late = tokio::spawn(async {});
    let err = registry
        .register("late", PHASE, LoopHandle::Async(late))
        .unwrap_err();
    assert_eq!(err.name, "late");
}

#[tokio::test]
async fn empty_registry_returns_empty_report() {
    let registry = LoopRegistry::new();
    let report = registry.shutdown_all(Duration::from_millis(10)).await;
    assert!(report.is_clean());
    assert_eq!(report.loop_count(), 0);
}

#[tokio::test]
async fn blocking_loop_laggard_is_reported_not_aborted() {
    let registry = LoopRegistry::new();
    // spawn_blocking with a short sleep that will exceed
    // our deadline — the report must flag it as a
    // laggard but NOT mark it aborted, because
    // `LoopHandle::Blocking` leaves it running.
    let handle = tokio::task::spawn_blocking(|| {
        std::thread::sleep(Duration::from_millis(500));
    });
    registry
        .register("blocking", PHASE, LoopHandle::Blocking(handle))
        .expect("register");

    let report = registry.shutdown_all(Duration::from_millis(30)).await;
    assert_eq!(report.laggards.len(), 1);
    assert_eq!(report.laggards[0].name, "blocking");
    assert!(!report.laggards[0].aborted);
}

#[tokio::test]
async fn mixed_clean_and_laggard_accounting() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();

    let mut r1 = watch.subscribe();
    let quick = tokio::spawn(async move { r1.wait_cancelled().await });
    registry
        .register("quick", PHASE, LoopHandle::Async(quick))
        .unwrap();

    let slow = tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    registry
        .register("slow", PHASE, LoopHandle::Async(slow))
        .unwrap();

    watch.signal();
    let report = registry.shutdown_all(Duration::from_millis(100)).await;
    assert_eq!(report.exited_clean, vec!["quick"]);
    assert_eq!(report.laggards.len(), 1);
    assert_eq!(report.laggards[0].name, "slow");
}

#[tokio::test]
async fn strict_shutdown_keeps_event_plane_blocked_for_no_abort_laggard() {
    use tokio::sync::{Notify, oneshot};

    let watch = Arc::new(ShutdownWatch::new());
    let registry = Arc::new(LoopRegistry::new());
    let (bus, mut shutdown_handle) = super::super::ShutdownBus::new(Arc::clone(&watch));
    let guard = bus.register_critical_task(ShutdownPhase::DrainingEventPlane, "strict-no-abort");
    let release = Arc::new(Notify::new());
    let (started_tx, started_rx) = oneshot::channel();
    let mut loop_shutdown = watch.subscribe();
    let loop_release = Arc::clone(&release);
    registry
        .register(
            "no-abort",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::AsyncNoAbort(tokio::spawn(async move {
                loop_shutdown.wait_cancelled().await;
                let _ = started_tx.send(());
                loop_release.notified().await;
            })),
        )
        .expect("register no-abort loop");

    let sequencer = bus.initiate();
    let strict_registry = Arc::clone(&registry);
    let strict_watch = Arc::clone(&watch);
    let strict = tokio::spawn(async move {
        let report = strict_registry
            .shutdown_phase_strict(
                &strict_watch,
                ShutdownPhase::DrainingEventPlane,
                Duration::from_millis(20),
            )
            .await;
        guard.report_drained();
        report
    });
    started_rx
        .await
        .expect("loop should receive shutdown signal");

    let blocked = tokio::time::timeout(
        Duration::from_millis(100),
        shutdown_handle.await_phase(ShutdownPhase::PersistingWatermarks),
    )
    .await
    .is_err();
    release.notify_one();
    let report = strict.await.expect("strict shutdown task should not panic");
    sequencer
        .await
        .expect("shutdown sequencer should not panic");

    assert!(
        blocked,
        "later shutdown phases advanced before no-abort exit"
    );
    assert_eq!(report.laggards.len(), 1);
    assert!(!report.laggards[0].aborted);
}

#[tokio::test]
async fn strict_shutdown_keeps_event_plane_blocked_for_blocking_laggard() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::oneshot;

    let watch = Arc::new(ShutdownWatch::new());
    let registry = Arc::new(LoopRegistry::new());
    let (bus, mut shutdown_handle) = super::super::ShutdownBus::new(Arc::clone(&watch));
    let guard = bus.register_critical_task(ShutdownPhase::DrainingEventPlane, "strict-blocking");
    let release = Arc::new(AtomicBool::new(false));
    let (started_tx, started_rx) = oneshot::channel();
    let loop_shutdown = watch.subscribe();
    let loop_release = Arc::clone(&release);
    registry
        .register(
            "blocking",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::Blocking(tokio::task::spawn_blocking(move || {
                while !loop_shutdown.is_cancelled() {
                    std::thread::sleep(Duration::from_millis(1));
                }
                let _ = started_tx.send(());
                while !loop_release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            })),
        )
        .expect("register blocking loop");

    let sequencer = bus.initiate();
    let strict_registry = Arc::clone(&registry);
    let strict_watch = Arc::clone(&watch);
    let strict = tokio::spawn(async move {
        let report = strict_registry
            .shutdown_phase_strict(
                &strict_watch,
                ShutdownPhase::DrainingEventPlane,
                Duration::from_millis(20),
            )
            .await;
        guard.report_drained();
        report
    });
    started_rx
        .await
        .expect("blocking loop should receive shutdown signal");

    let blocked = tokio::time::timeout(
        Duration::from_millis(100),
        shutdown_handle.await_phase(ShutdownPhase::PersistingWatermarks),
    )
    .await
    .is_err();
    release.store(true, Ordering::SeqCst);
    let report = strict.await.expect("strict shutdown task should not panic");
    sequencer
        .await
        .expect("shutdown sequencer should not panic");

    assert!(
        blocked,
        "later shutdown phases advanced before blocking loop exit"
    );
    assert_eq!(report.laggards.len(), 1);
    assert!(!report.laggards[0].aborted);
}

/// A loop that overruns the budget must not make every loop joined after
/// it a laggard: those exited on the signal, within the budget.
#[tokio::test]
async fn a_slow_loop_does_not_make_later_loops_laggards() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();
    registry
        .register(
            "slow",
            ShutdownPhase::DrainingControlPlane,
            LoopHandle::Async(tokio::spawn(async {
                tokio::time::sleep(Duration::from_secs(10)).await;
            })),
        )
        .expect("register slow loop");
    let mut prompt_rx = watch.subscribe();
    registry
        .register(
            "prompt",
            ShutdownPhase::DrainingControlPlane,
            LoopHandle::Async(tokio::spawn(
                async move { prompt_rx.wait_cancelled().await },
            )),
        )
        .expect("register prompt loop");

    let report = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingControlPlane,
            Duration::from_millis(50),
        )
        .await;
    assert_eq!(report.exited_clean, vec!["prompt"]);
    let laggards: Vec<&str> = report.laggards.iter().map(|l| l.name).collect();
    assert_eq!(laggards, vec!["slow"]);
}

#[tokio::test]
async fn control_plane_drain_joins_only_its_own_phase() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();

    let mut cp_rx = watch.subscribe();
    registry
        .register(
            "cp",
            ShutdownPhase::DrainingControlPlane,
            LoopHandle::Async(tokio::spawn(async move { cp_rx.wait_cancelled().await })),
        )
        .expect("register control plane loop");

    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    registry
        .register(
            "ep",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::Async(tokio::spawn(async move {
                let _ = release_rx.await;
            })),
        )
        .expect("register event plane loop");

    let cp_report = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingControlPlane,
            Duration::from_millis(200),
        )
        .await;
    assert_eq!(cp_report.exited_clean, vec!["cp"]);
    assert_eq!(
        registry.live_count_at(ShutdownPhase::DrainingControlPlane),
        0
    );

    // The Data Plane drain runs next and finds nothing to join: the
    // Control Plane loop is already gone and the Event Plane loop is
    // not its business.
    let dp_report = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingDataPlane,
            Duration::from_millis(50),
        )
        .await;
    assert_eq!(dp_report.loop_count(), 0);

    release_tx.send(()).expect("release event plane loop");
    let ep_report = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingEventPlane,
            Duration::from_millis(200),
        )
        .await;
    assert_eq!(ep_report.exited_clean, vec!["ep"]);
    assert_eq!(registry.live_count(), 0);
}

#[tokio::test]
async fn later_phase_loop_survives_an_earlier_drain() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();

    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    registry
        .register(
            "late-phase",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::Async(tokio::spawn(async move {
                let _ = release_rx.await;
            })),
        )
        .expect("register");

    let early = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingControlPlane,
            Duration::from_millis(30),
        )
        .await;
    assert_eq!(early.loop_count(), 0, "earlier phase must join nothing");
    assert_eq!(registry.live_count_at(ShutdownPhase::DrainingEventPlane), 1);

    release_tx.send(()).expect("release loop");
    let late = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingEventPlane,
            Duration::from_millis(200),
        )
        .await;
    assert_eq!(late.exited_clean, vec!["late-phase"]);
}

#[tokio::test]
async fn register_after_first_phase_drain_rejected() {
    let watch = Arc::new(ShutdownWatch::new());
    let registry = LoopRegistry::new();

    let _ = registry
        .shutdown_phase_strict(
            &watch,
            ShutdownPhase::DrainingControlPlane,
            Duration::from_millis(10),
        )
        .await;

    let late = tokio::spawn(async {});
    let err = registry
        .register(
            "late",
            ShutdownPhase::DrainingEventPlane,
            LoopHandle::Async(late),
        )
        .unwrap_err();
    assert_eq!(err.name, "late");
}
