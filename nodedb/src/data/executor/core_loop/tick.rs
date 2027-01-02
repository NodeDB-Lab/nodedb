// SPDX-License-Identifier: BUSL-1.1

use tracing::warn;

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
use crate::data::io::io_metrics::{TIER_CRITICAL, TIER_HIGH, TIER_LOW};

use super::super::task::{ExecutionTask, TaskState};
use super::CoreLoop;

impl CoreLoop {
    /// Drain incoming requests from the SPSC bridge into the priority queues.
    ///
    /// The number of requests drained per call is bounded by `spsc_read_depth`,
    /// which is reduced under Critical memory pressure and set to zero under
    /// Emergency. Each request is routed to the Critical, High, or Low tier
    /// based on `Request.priority`.
    pub fn drain_requests(&mut self) {
        if self.throttle.suspends_reads() {
            // Intake suspended. In-flight tasks still answer, so the
            // response ring drains and the condition clears itself.
            return;
        }
        let depth = self.throttle.read_depth();
        let mut batch = Vec::new();
        // A disconnected producer here means the Control Plane is gone, which
        // only happens as the process itself terminates: a core thread has no
        // shutdown signal of its own and relies on process exit. Whatever is
        // already buffered is still drained and executed; there is no separate
        // action for the core to take, so the flag is not acted on.
        let (_drained, _control_plane_gone) = self.request_rx.drain_into(&mut batch, depth);
        for br in batch {
            self.floors
                .applied_prefix
                .observe_outcome_floor(br.outcome_floor);
            self.keep_write_set_journal(br.inner.request_id.as_u64(), br.journal);
            self.task_queue
                .push(ExecutionTask::with_cancel_flag(br.inner, br.cancel_flag));
        }
    }

    /// Process the next pending task using the 8:4:2 priority drain ratio.
    ///
    /// Advances `self.drain_cycle` by one slot and returns `true` if a task
    /// was processed.
    pub fn poll_one(&mut self) -> bool {
        let Some(qt) = self.task_queue.pop_next(&mut self.drain_cycle) else {
            return false;
        };

        // Record IO wait from enqueue to execution start.
        let wait_ns = qt.enqueued_at.elapsed().as_nanos() as u64;
        use crate::bridge::envelope::Priority;
        let tier = match qt.task.request.priority {
            Priority::Background | Priority::Normal => TIER_LOW,
            Priority::High => TIER_HIGH,
            Priority::Critical => TIER_CRITICAL,
        };
        self.io_metrics.record_wait(tier, wait_ns);

        // A task that touches what an install holds waits for its release.
        // A plain REINDEX starts its rebuilds and waits for their cutovers.
        // A refresh wait waits for its cut to fold.
        if let Some(task) = self.hold_fenced(qt.task)
            && let Some(task) = self.hold_plain_reindex(task)
            && let Some(task) = self.hold_cagg_refresh_cut(task)
            && let Some(task) = self.hold_cagg_refresh_await(task)
            && let Some(task) = self.hold_cagg_read(task)
        {
            self.run_task(task);
        }
        true
    }

    /// Execute `task` and send its response: an idempotent replay answers
    /// from the cache, and an expired task answers that it never started.
    /// A stream install that parks answers in the tick that ends it.
    pub(in crate::data::executor) fn run_task(&mut self, mut task: ExecutionTask) {
        let journal = self.take_journal_group(&task);
        if let Some(key) = task.request.idempotency_key
            && let Some(succeeded) = self.idempotency.outcome(key)
        {
            let response = if succeeded {
                self.response_ok(&task)
            } else {
                self.response_error(&task, ErrorCode::DuplicateWrite)
            };
            if let Err(e) = self
                .response_tx
                .try_push(BridgeResponse { inner: response })
            {
                warn!(core = self.core_id, error = %e, "failed to send idempotent response");
            }
            return;
        }

        if task.is_expired() {
            task.state = TaskState::Failed;
            let response = Response {
                request_id: task.request_id(),
                status: Status::Error,
                attempt: 1,
                partial: false,
                payload: Payload::empty(),
                watermark_lsn: self.watermark,
                // The task never started, so nothing it would write ran.
                error_code: Some(Box::new(ErrorCode::ExpiredBeforeExecution)),
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            };
            self.answer_task(&task, response);
            return;
        }

        let start = self.begin_run(&mut task, journal);
        let resp = self.execute_with_journal(&task, start.permit);
        // A parked install's response is a placeholder that never leaves:
        // the task answers when its install ends.
        let Some(task) = self.park_yielded(task, start.journalled) else {
            return;
        };
        self.complete_run(task, start.journalled, resp);
    }

    /// Run one iteration of the event loop: drain requests, process tasks.
    ///
    /// After processing, update the per-priority queue-depth gauges so the
    /// Prometheus endpoint reflects the post-tick state.
    pub fn tick(&mut self) -> usize {
        // While an install fence is armed, the hooks that install indexes
        // or cut over rebuilds skip, and the aggregate hook folds nothing:
        // each writes storage or flushes a memtable an install in flight
        // owns.
        if !self.has_install_fence() {
            self.poll_build_completions();
            self.poll_pending_reindex();
            self.poll_ts_flush_completions();
        }
        self.answer_reindex_waiters();
        // A held refresh wait or aggregate read folds its own backlog here,
        // so it completes without the maintenance pass.
        self.drive_cagg_waiters();
        // Adjust SPSC read depth based on current memory pressure.
        self.apply_spsc_pressure();
        self.drain_requests();
        // A parked install runs one slice, ahead of the tasks it lets run.
        let mut processed = self.drive_parked_install();
        // Waiters past their deadline answer, and a fail-stopped core
        // refuses them.
        processed += self.sweep_fence_waiters();
        while !self.task_queue.is_empty() {
            // A fail-stopped core serves nothing, including the rest of the
            // queue behind the request that stopped it. An edge commit outside
            // a task, such as a purge pass, stops it here.
            if self.stop_on_edge_commit_fault() || self.fail_stop.is_stopped() {
                processed += self.refuse_queued_while_stopped();
                break;
            }
            let batched = self.poll_write_batch();
            if batched > 0 {
                processed += batched;
                continue;
            }
            if self.poll_one() {
                processed += 1;
            } else {
                break;
            }
        }

        // Update queue-depth gauges after draining.
        self.io_metrics
            .record_queue_depth(TIER_CRITICAL, self.task_queue.critical_len() as u64);
        self.io_metrics
            .record_queue_depth(TIER_HIGH, self.task_queue.high_len() as u64);
        self.io_metrics
            .record_queue_depth(TIER_LOW, self.task_queue.low_len() as u64);

        processed
    }
}

#[cfg(test)]
#[path = "tick_tests.rs"]
mod tests;
