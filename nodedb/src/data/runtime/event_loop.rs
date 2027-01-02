// SPDX-License-Identifier: BUSL-1.1

//! The steady-state core loop: poll → drain → tick → checkpoint → repeat.
//!
//! Entered only once boot recovery is complete and the core has signalled
//! readiness; nothing here participates in the boot ordering.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Instant;

use tracing::{error, warn};

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::data::core_health::{CoreHealthWatchdog, MAX_CONSECUTIVE_PANICS, PANIC_WINDOW_SECS};
use crate::data::eventfd::EventFd;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

/// Maximum idle poll timeout in milliseconds.
///
/// Even without signals, cores wake periodically to run maintenance
/// (e.g., deferred retry polling, metrics flush).
const IDLE_POLL_TIMEOUT_MS: i32 = 100;

/// Maximum requests to process per event loop iteration before
/// yielding to maintenance tasks. Prevents maintenance starvation
/// under sustained high write load.
const MAX_TASKS_PER_ITERATION: usize = 256;

/// Run this core's event loop forever: poll → drain → tick → checkpoint.
///
/// Never returns — the core thread lives in here for the process's lifetime.
pub(super) fn run_event_loop(
    core: &mut CoreLoop,
    core_id: usize,
    efd: &EventFd,
    checkpoint_interval: std::time::Duration,
) {
    let mut watchdog = CoreHealthWatchdog::new();
    let mut last_checkpoint = Instant::now();
    let mut last_event_emit = Instant::now();
    let mut heartbeat_interval = heartbeat_interval_with_jitter();

    // Resolved once: the Control Plane stall monitor reads this counter to
    // tell a core that is idle from one that has stopped completing
    // iterations. Cloning the `Arc` here keeps the slot borrow independent of
    // the `&mut CoreLoop` the loop body needs. `None` only when this core was
    // spawned without system metrics (test harnesses).
    let metrics = core.metrics().map(std::sync::Arc::clone);
    let liveness = metrics
        .as_ref()
        .and_then(|m| m.core_heartbeats.slot(core_id));

    loop {
        // First statement in the iteration, before the poll and before any
        // work, so a loop wedged anywhere below — including inside a single
        // long `tick()` — stops advancing this counter. Relaxed: the reader
        // compares the value against its own earlier sample and orders
        // nothing else against it.
        if let Some(beat) = liveness {
            beat.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }

        // Block until signaled or timeout. A parked install runs its next
        // slice without waiting. A degraded core leaves it parked until the
        // cooldown ends, and waits.
        let timeout = if core.has_parked_install() && !watchdog.is_degraded() {
            0
        } else {
            IDLE_POLL_TIMEOUT_MS
        };
        efd.poll_wait(timeout);

        // Drain all accumulated signals.
        while efd.drain() > 0 {}

        // If degraded, drain and reject all pending requests.
        if watchdog.is_degraded() {
            drain_and_reject(core, core_id);
            continue;
        }

        // Process pending requests with panic isolation.
        // Bounded to MAX_TASKS_PER_ITERATION to prevent maintenance
        // starvation under sustained high load.
        let mut tasks_processed = 0usize;
        loop {
            // catch_unwind requires FnOnce: &mut core is not UnwindSafe
            // by default, but we explicitly opt in. The CoreLoop state
            // may be partially inconsistent after a panic (e.g., a
            // half-inserted HNSW node), but:
            //   - Reads are safe: stale or partial data is better than dead core.
            //   - Writes: the WAL ensures crash consistency on replay;
            //     a panicked write was never acknowledged to the client.
            //   - The watchdog degrades the core before repeated panics
            //     can compound corruption.
            let result = catch_unwind(AssertUnwindSafe(|| core.tick()));

            match result {
                Ok(0) => break, // No more pending requests.
                Ok(_) => {
                    watchdog.record_success();
                    tasks_processed += 1;
                    if tasks_processed >= MAX_TASKS_PER_ITERATION {
                        break; // Yield to maintenance.
                    }
                }
                Err(panic_payload) => {
                    // Extract panic message for logging.
                    let msg =
                        crate::data::panic_payload::panic_payload_to_string(panic_payload.as_ref());
                    error!(
                        core_id,
                        panic_count = watchdog.consecutive_panics + 1,
                        message = %msg,
                        "data plane core caught panic during tick"
                    );

                    let is_degraded = watchdog.record_panic();
                    if is_degraded {
                        error!(
                            core_id,
                            threshold = MAX_CONSECUTIVE_PANICS,
                            window_secs = PANIC_WINDOW_SECS,
                            "core entered DEGRADED mode — rejecting all requests"
                        );
                        drain_and_reject(core, core_id);
                    }

                    // The panicked tick may have consumed a request from
                    // the queue without sending a response. The in-flight
                    // request's oneshot channel in RequestTracker will
                    // time out on the Control Plane side (deadline expiry),
                    // which is the correct behavior — the client sees
                    // DEADLINE_EXCEEDED rather than hanging forever.

                    break; // Exit inner loop; re-enter poll_wait.
                }
            }
        }

        // Periodic vector checkpoint (when idle and interval elapsed).
        //
        // The sparse-vector flush must not ride along here: this timer has
        // no ordering relationship with the coordinated checkpoint that
        // authorises WAL truncation, so a flush driven from here could
        // land AFTER the truncation that already deleted the records it
        // was meant to make redundant. `execute_checkpoint` is the only
        // place a flush can
        // both make state durable and report the LSN that authorises
        // deleting its WAL, so that is where it belongs.
        //
        // For the same reason this flush does not advance
        // `vector_durable_lsn` on success: only a flush ordered against
        // the truncation it authorises may raise the floor the
        // coordinated checkpoint clamps to. This one is an
        // opportunistic head start, so its only obligations are to make
        // the bytes durable and to say so when it cannot.
        // A fail-stopped core publishes nothing: restart rebuilds its state
        // from the WAL, and a checkpoint of the unknown state would stand in
        // for that rebuild.
        // An armed install fence skips the checkpoint and leaves it due: an
        // install in flight owns the state a checkpoint would publish.
        let stopped = core.is_fail_stopped();
        if !stopped && !core.has_install_fence() && last_checkpoint.elapsed() >= checkpoint_interval
        {
            if let Err(e) = core.checkpoint_vector_indexes() {
                warn!(
                    core = core_id,
                    error = %e,
                    "periodic vector checkpoint failed; the coordinated checkpoint \
                     will clamp its reported LSN if it fails there too"
                );
            }
            last_checkpoint = Instant::now();
        }

        // Failpoint hook outside `catch_unwind` so process tests can trigger
        // an unexpected core-thread panic deterministically.
        #[cfg(feature = "failpoints")]
        check_fatal_panic_failpoint(core);

        // Periodic compaction + maintenance (tombstone cleanup, CSR compact, edge sweep).
        if !stopped {
            core.maybe_run_maintenance();
        }

        // Heartbeat: if no user writes for ~1 second (±100ms jitter),
        // emit a heartbeat to advance the Event Plane's partition
        // watermark. Without this, streaming MV global_watermark()
        // stalls on idle partitions. Jitter prevents multi-core
        // thundering herd when all cores go idle simultaneously.
        if tasks_processed > 0 {
            last_event_emit = Instant::now();
        } else if last_event_emit.elapsed() >= heartbeat_interval {
            core.emit_heartbeat();
            last_event_emit = Instant::now();
            heartbeat_interval = heartbeat_interval_with_jitter();
        }
    }
}

/// Drain all pending requests from a core's SPSC queue and send back
/// `CoreDegraded` error responses. Used when the watchdog has flagged
/// the core as unhealthy. Waiters left the queue before every task still
/// queued, so they are refused first. A parked install stays parked, and
/// its next slice runs once the cooldown ends.
fn drain_and_reject(core: &mut CoreLoop, core_id: usize) {
    core.drain_requests();
    for task in core.take_fence_waiters() {
        reject_degraded(core, core_id, &task);
    }
    while let Some(task) = core.task_queue.pop_front() {
        reject_degraded(core, core_id, &task);
    }
}

/// Answer `task`, which the degraded core never runs.
fn reject_degraded(core: &mut CoreLoop, core_id: usize, task: &ExecutionTask) {
    // The task never runs, so its group gets no write set.
    core.drop_journal_group(task.request_id().as_u64());
    let response = Response {
        request_id: task.request_id(),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: core.watermark,
        error_code: Some(Box::new(ErrorCode::Internal {
            detail: format!("core-{core_id} is degraded after repeated panics"),
        })),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    };
    if let Err(e) = core
        .response_tx
        .try_push(BridgeResponse { inner: response })
    {
        warn!(core_id, error = %e, "failed to send degraded-rejection response");
    }
}

/// Compute heartbeat interval with ±100ms jitter.
///
/// Returns a Duration in the range [900ms, 1100ms]. The jitter spreads
/// heartbeat emissions across cores so they don't all fire in the same
/// poll iteration when the system goes idle.
///
/// Uses a fast splitmix64-style hash of the current timestamp nanos to
/// produce pseudo-random jitter without requiring the `rand` crate in
/// production code (it's dev-only).
fn heartbeat_interval_with_jitter() -> std::time::Duration {
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    // splitmix64
    let mut x = seed;
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    // Map to [0, 200] → offset by -100 → [-100, +100] ms.
    let jitter_ms = (x % 201) as i64 - 100;
    std::time::Duration::from_millis((1000 + jitter_ms) as u64)
}

#[cfg(feature = "failpoints")]
fn check_fatal_panic_failpoint(core: &CoreLoop) {
    use crate::fail_point::{FailAction, lookup};

    let Some(action) = lookup(core.fail_scope(), "data_core::fatal_panic") else {
        return;
    };
    let core_id = core.core_id();
    let should_panic = match action {
        FailAction::Panic => core_id == 0,
        FailAction::Fail(target) => {
            let target = target.trim();
            if target.is_empty() {
                core_id == 0
            } else {
                target.parse::<usize>().ok() == Some(core_id)
                    || target == format!("core{core_id}")
                    || target == format!("core-{core_id}")
            }
        }
        FailAction::WaitForFile(path) => core_id == 0 && path.exists(),
        FailAction::Abort | FailAction::Sleep(_) => false,
    };
    if should_panic {
        panic!("failpoint: data_core::fatal_panic");
    }
}
