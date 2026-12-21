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
#[path = "core_liveness_monitor_tests.rs"]
mod tests;
