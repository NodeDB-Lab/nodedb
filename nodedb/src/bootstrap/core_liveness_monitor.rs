// SPDX-License-Identifier: BUSL-1.1

//! Control Plane monitor that watches Data Plane core OS thread handles and
//! latches any unexpected exit or panic into [`CoreFailStops`].
//!
//! A panic inside `CoreLoop::tick()` is caught by `catch_unwind` and handled
//! by the per-core watchdog. A panic outside `catch_unwind` (or an unexpected
//! thread return) terminates the core OS thread silently unless its
//! `JoinHandle` is polled. This loop reaps finished handles once per poll
//! interval, records the first stop into `SystemMetrics::core_fail_stops`,
//! and wakes the bridge response poller so outstanding requests fail with
//! `"core-<id> is gone"` instead of waiting for their deadlines.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::MissedTickBehavior;

use crate::control::metrics::CoreFailStopReport;
use crate::control::state::SharedState;

/// Poll cadence for checking whether any Data Plane core thread exited.
const LIVENESS_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Reap any Data Plane core thread handle that has finished and classify how
/// it terminated.
///
/// Consumes each finished slot (`slot.take()`) so repeated calls never report
/// the same dead core twice.
pub(crate) fn reap_finished_cores(
    handles: &mut [Option<std::thread::JoinHandle<()>>],
) -> Vec<CoreFailStopReport> {
    let mut reports = Vec::new();
    for (core_id, slot) in handles.iter_mut().enumerate() {
        if !slot
            .as_ref()
            .is_some_and(std::thread::JoinHandle::is_finished)
        {
            continue;
        }
        let Some(handle) = slot.take() else {
            continue;
        };
        let (cause, detail) = match handle.join() {
            Err(payload) => (
                "thread_panicked",
                crate::data::panic_payload::panic_payload_to_string(payload.as_ref()),
            ),
            Ok(()) => (
                "thread_exited",
                "data plane core thread exited unexpectedly".to_string(),
            ),
        };
        reports.push(CoreFailStopReport {
            core_id,
            cause,
            detail,
        });
    }
    reports
}

/// Spawn the Control Plane loop that reaps dead Data Plane core threads,
/// records them as latched fail-stops, and wakes the response poller.
pub fn spawn_core_liveness_monitor(
    shared: &Arc<SharedState>,
    core_handles: Vec<std::thread::JoinHandle<()>>,
) {
    if core_handles.is_empty() {
        return;
    }
    let shared_monitor = Arc::clone(shared);
    crate::control::shutdown::spawn_loop(
        &shared.loop_registry,
        &shared.shutdown,
        "core_liveness_monitor",
        crate::control::shutdown::ShutdownPhase::DrainingControlPlane,
        move |mut shutdown| async move {
            let arrivals = shared_monitor
                .dispatcher
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .response_arrivals();
            let mut handles: Vec<Option<std::thread::JoinHandle<()>>> =
                core_handles.into_iter().map(Some).collect();
            let mut tick = tokio::time::interval(LIVENESS_POLL_INTERVAL);
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

            loop {
                tokio::select! {
                    _ = shutdown.wait_cancelled() => break,
                    _ = tick.tick() => {}
                }
                if shutdown.is_cancelled() {
                    break;
                }

                for report in reap_finished_cores(&mut handles) {
                    tracing::error!(
                        core_id = report.core_id,
                        cause = report.cause,
                        detail = %report.detail,
                        "data plane core thread exited unexpectedly; marking node degraded"
                    );
                    crate::diag::data_plane_core_fail_stopped(
                        report.core_id,
                        report.cause,
                        &report.detail,
                    );
                    if let Some(metrics) = shared_monitor.system_metrics.as_ref() {
                        metrics.core_fail_stops.record(report);
                    }
                    arrivals.notify_one();
                }
            }
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn wait_until_finished(handle: Option<&std::thread::JoinHandle<()>>) {
        let h = handle.expect("expected live slot");
        let deadline = Instant::now() + Duration::from_secs(2);
        while !h.is_finished() {
            assert!(Instant::now() < deadline, "thread did not finish within 2s");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn reap_finished_cores_returns_empty_while_threads_are_alive() {
        let (tx0, rx0) = std::sync::mpsc::channel::<()>();
        let (tx1, rx1) = std::sync::mpsc::channel::<()>();
        let mut handles = vec![
            Some(std::thread::spawn(move || {
                let _ = rx0.recv();
            })),
            Some(std::thread::spawn(move || {
                let _ = rx1.recv();
            })),
        ];

        let reports = reap_finished_cores(&mut handles);
        assert!(reports.is_empty());
        assert!(handles[0].is_some());
        assert!(handles[1].is_some());

        drop(tx0);
        drop(tx1);
        for slot in &mut handles {
            if let Some(h) = slot.take() {
                h.join().expect("clean thread exit");
            }
        }
    }

    #[test]
    fn reap_finished_cores_reaps_panicking_thread_once_and_is_idempotent() {
        let mut handles = vec![Some(std::thread::spawn(|| {
            panic!("boom on core 0");
        }))];

        wait_until_finished(handles[0].as_ref());

        let reports = reap_finished_cores(&mut handles);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].core_id, 0);
        assert_eq!(reports[0].cause, "thread_panicked");
        assert!(
            reports[0].detail.contains("boom on core 0"),
            "unexpected detail: {}",
            reports[0].detail
        );
        assert!(handles[0].is_none());

        let second = reap_finished_cores(&mut handles);
        assert!(second.is_empty());
    }

    #[test]
    fn reap_finished_cores_reaps_cleanly_exiting_thread_once() {
        let (tx0, rx0) = std::sync::mpsc::channel::<()>();
        let mut handles = vec![
            Some(std::thread::spawn(move || {
                let _ = rx0.recv();
            })),
            Some(std::thread::spawn(|| {})),
        ];

        wait_until_finished(handles[1].as_ref());

        let reports = reap_finished_cores(&mut handles);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].core_id, 1);
        assert_eq!(reports[0].cause, "thread_exited");
        assert_eq!(
            reports[0].detail,
            "data plane core thread exited unexpectedly"
        );
        assert!(handles[0].is_some());
        assert!(handles[1].is_none());

        let second = reap_finished_cores(&mut handles);
        assert!(second.is_empty());

        drop(tx0);
        if let Some(h) = handles[0].take() {
            h.join().expect("clean thread exit");
        }
    }
}
