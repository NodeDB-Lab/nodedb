// SPDX-License-Identifier: BUSL-1.1

//! The participant that holds [`ShutdownPhase::DrainingDataPlane`].
//!
//! # What the phase promises
//!
//! Every Data Plane core has stopped accepting new work and has finished what
//! it already had. Until this supervisor reports drained, the bus does not
//! advance, so no later phase — Event Plane drain, watermark persist, final WAL
//! fsync — runs while a core is still executing.
//!
//! # How it keeps the promise
//!
//! [`Dispatcher::begin_data_plane_drain`] closes the enqueue gate under the
//! dispatcher mutex, which is the mutex every enqueue already takes. After that
//! call returns, nothing new can reach a core. The supervisor then polls
//! `Dispatcher::data_plane_pending` until every core owes nothing.
//!
//! The whole drain reads Control-Plane state. The Data Plane keeps the SPSC
//! bridge as its only channel, runs no tokio task, and shares no lock with this
//! path.
//!
//! # What "finished" covers
//!
//! - Requests staged in a core's weighted-fair queue.
//! - Requests sitting in a core's SPSC request ring.
//! - The task a core is executing right now, including its io_uring reads and
//!   writes: every ring the Data Plane owns is submitted and reaped inside the
//!   call that issued it, so a completed task has no outstanding completion.
//! - The response for each of those, routed back to its waiting session.
//!
//! # What it deliberately does not cover
//!
//! - WAL durability. The Control Plane appends a write's WAL record before it
//!   dispatches the request, so no WAL append rides on a Data Plane core.
//!   Making that log durable is [`ShutdownPhase::WalFsync`]'s job.
//! - Core-local maintenance — compaction, tombstone sweeps, periodic vector
//!   checkpoints — and off-core HNSW index builds. None is client-visible work
//!   and each is rebuilt from durable state on restart.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tracing::{error, info};

use crate::bridge::dispatch::{CorePending, Dispatcher};
use crate::control::state::SharedState;

use super::bus::ShutdownBus;
use super::phase::ShutdownPhase;

/// How often the supervisor re-checks whether the cores still owe work.
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Latch that says whether the Data Plane drain has finished.
///
/// The response poller reads it: it must keep routing Data Plane responses
/// while the drain is waiting for them, and stop once the drain is over.
#[derive(Debug, Default)]
pub struct DataPlaneDrain {
    complete: AtomicBool,
    notify: Notify,
}

impl DataPlaneDrain {
    /// A fresh latch, not yet complete.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Whether the drain has finished. True after a clean drain and after an
    /// expired one — in both cases the phase is over.
    pub fn is_complete(&self) -> bool {
        self.complete.load(Ordering::Acquire)
    }

    /// Latch the drain as finished and wake every waiter. Idempotent, so a
    /// second shutdown signal arriving mid-drain reports nothing twice.
    pub fn mark_complete(&self) {
        self.complete.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Resolve once the drain has finished.
    pub async fn wait_complete(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Arm before the check so a `mark_complete` landing between the two
            // still wakes this waiter.
            notified.as_mut().enable();
            if self.is_complete() {
                return;
            }
            notified.await;
        }
    }
}

/// Outcome of one Data Plane drain.
#[derive(Debug, Clone)]
pub struct DataPlaneDrainReport {
    /// Cores that still owed work when the drain ended. Empty on a clean drain.
    pub pending: Vec<CorePending>,
    /// How long the drain took.
    pub elapsed: Duration,
    /// True when the drain ended on its deadline rather than on completion.
    pub timed_out: bool,
}

impl DataPlaneDrainReport {
    /// Whether every core finished within the deadline.
    pub fn is_clean(&self) -> bool {
        !self.timed_out && self.pending.is_empty()
    }
}

fn lock_dispatcher(shared: &SharedState) -> std::sync::MutexGuard<'_, Dispatcher> {
    match shared.dispatcher.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            error!(
                target: "shutdown",
                "dispatcher mutex poisoned during the data plane drain — recovering"
            );
            poisoned.into_inner()
        }
    }
}

/// Close the enqueue gate, then wait for every core to finish what it holds.
///
/// The wait is bounded by `deadline`. On expiry the supervisor answers every
/// request the cores still hold with an error and lets shutdown proceed: a core
/// wedged on one slow task must not hold the process open.
pub async fn drain_data_plane_cores(
    shared: &SharedState,
    deadline: Duration,
) -> DataPlaneDrainReport {
    let start = Instant::now();
    lock_dispatcher(shared).begin_data_plane_drain();

    loop {
        // Routing responses is what clears the outstanding set, so the drain
        // does it itself rather than depending on the response poller's timing.
        shared.poll_and_route_responses();

        let pending = {
            let dispatcher = lock_dispatcher(shared);
            dispatcher.wake_all_cores();
            dispatcher.data_plane_pending()
        };
        if pending.is_empty() {
            return DataPlaneDrainReport {
                pending,
                elapsed: start.elapsed(),
                timed_out: false,
            };
        }
        if start.elapsed() >= deadline {
            let abandoned = lock_dispatcher(shared).abandon_data_plane_work();
            for response in abandoned {
                shared.tracker.complete(response);
            }
            return DataPlaneDrainReport {
                pending,
                elapsed: start.elapsed(),
                timed_out: true,
            };
        }
        tokio::time::sleep(DRAIN_POLL_INTERVAL).await;
    }
}

/// Register the Data Plane drain barrier and spawn the task that runs it.
///
/// Registration happens synchronously, before this returns, so the bus cannot
/// enter `DrainingDataPlane` without this barrier in place. The task is
/// critical: the bus waits for it past the per-phase budget, because a later
/// phase running while a core still executes is the exact defect the phase
/// exists to prevent. The wait inside the task carries its own deadline, so
/// "critical" never means "unbounded".
pub fn spawn_data_plane_drain_supervisor(
    shared: Arc<SharedState>,
    bus: &ShutdownBus,
    deadline: Duration,
) -> tokio::task::JoinHandle<()> {
    let mut guard =
        bus.register_critical_task(ShutdownPhase::DrainingDataPlane, "data_plane::cores");

    tokio::spawn(async move {
        guard.await_signal().await;
        let report = drain_data_plane_cores(&shared, deadline).await;
        if report.is_clean() {
            info!(
                target: "shutdown",
                duration_ms = report.elapsed.as_millis() as u64,
                "every data plane core finished its in-flight work"
            );
        } else {
            let offenders: Vec<String> = report.pending.iter().map(|p| p.to_string()).collect();
            error!(
                target: "shutdown",
                duration_ms = report.elapsed.as_millis() as u64,
                deadline_ms = deadline.as_millis() as u64,
                offenders = ?offenders,
                "data plane drain deadline expired — the work these cores still held was \
                 failed back to its callers and shutdown proceeds"
            );
        }
        shared.data_plane_drain.mark_complete();
        guard.report_drained();
    })
}

#[cfg(test)]
#[path = "data_plane_tests.rs"]
mod tests;
