// SPDX-License-Identifier: BUSL-1.1

use crate::bridge::envelope::{PhysicalPlan, Request};
use crate::types::{Lsn, RequestId};

/// An execution task on a Data Plane core.
///
/// Wraps a `Request` envelope with execution state tracking.
/// This type is `!Send` — it lives and dies on a single core.
pub struct ExecutionTask {
    /// The original request envelope.
    pub request: Request,

    /// Current execution state.
    pub state: TaskState,

    /// WAL LSN the Control Plane allocated for this write at wal-dispatch time,
    /// carried alongside the request so the apply chokepoint can note the
    /// write as applied (see
    /// [`CoreLoop::note_write`](crate::data::executor::core_loop::CoreLoop)).
    /// `None` for reads, control ops, and writes whose LSN is not threaded:
    /// the note is skipped rather than taken at a wrong LSN.
    /// Copied from [`Request::wal_lsn`](crate::bridge::envelope::Request) in
    /// [`ExecutionTask::new`] — the request envelope is the cross-plane channel
    /// that carries the allocated LSN from Control Plane to this core.
    pub wal_lsn: Option<Lsn>,

    /// Wall-clock instant (ms since epoch) the Control Plane resolved at
    /// WAL-append time, carried alongside the request so live apply installs
    /// the SAME instant the durable WAL record carries rather than re-reading
    /// the clock. A TTL-bearing KV write resolves its expiry against it, and a
    /// timeseries ingest stamps its untimed rows with it. Re-reading the clock
    /// at apply time would let the live value disagree with the durable one,
    /// and replay would recompute it at restart time. `None` for other
    /// writes and reads.
    /// Copied from [`Request::resolved_now_ms`](crate::bridge::envelope::Request)
    /// in [`ExecutionTask::new`], same as `wal_lsn`.
    pub resolved_now_ms: Option<u64>,

    /// Optional cooperative cancellation flag propagated from
    /// [`BridgeRequest::cancel_flag`](crate::bridge::dispatch::BridgeRequest).
    /// Always `None` for already-ordered work (`AlreadyOrdered`).
    pub cancel_flag: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

/// Lifecycle states for a Data Plane task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    /// Queued, waiting for core capacity.
    Pending,
    /// Actively executing (io_uring submitted, SIMD running, etc.)
    Running,
    /// Completed successfully — response ready to send back.
    Completed,
    /// Cancelled by Control Plane.
    Cancelled,
    /// Failed with error.
    Failed,
}

impl ExecutionTask {
    pub fn new(request: Request) -> Self {
        // The request envelope is the only Control->Data channel: copy the
        // allocated write LSN and resolved TTL instant off it so the apply
        // chokepoints on this core can note the write and install the same
        // expiry instant the WAL record carries.
        let wal_lsn = request.wal_lsn;
        let resolved_now_ms = request.resolved_now_ms;
        Self {
            request,
            state: TaskState::Pending,
            wal_lsn,
            resolved_now_ms,
            cancel_flag: None,
        }
    }

    /// Construct a task carrying an optional cooperative cancel flag from the
    /// bridge envelope. Already-ordered work ignores the flag.
    pub fn with_cancel_flag(
        request: Request,
        cancel_flag: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        let wal_lsn = request.wal_lsn;
        let resolved_now_ms = request.resolved_now_ms;
        let cancel_flag = if matches!(
            request.admission,
            crate::bridge::envelope::Admission::Exempt(
                crate::bridge::envelope::ExemptReason::AlreadyOrdered
            )
        ) {
            None
        } else {
            cancel_flag
        };
        Self {
            request,
            state: TaskState::Pending,
            wal_lsn,
            resolved_now_ms,
            cancel_flag,
        }
    }

    /// Construct a task carrying the WAL LSN allocated for its write.
    /// `resolved_now_ms` is `None` — callers needing a resolved TTL instant on
    /// a directly-constructed task should go through [`ExecutionTask::new`].
    pub fn with_wal_lsn(request: Request, wal_lsn: Option<Lsn>) -> Self {
        Self {
            request,
            state: TaskState::Pending,
            wal_lsn,
            resolved_now_ms: None,
            cancel_flag: None,
        }
    }

    /// WAL LSN allocated for this write, if any.
    pub fn wal_lsn(&self) -> Option<Lsn> {
        self.wal_lsn
    }

    /// Wall-clock instant the Control Plane resolved for this write, if any.
    /// See the field doc on [`ExecutionTask::resolved_now_ms`].
    pub fn resolved_now_ms(&self) -> Option<u64> {
        self.resolved_now_ms
    }

    pub fn request_id(&self) -> RequestId {
        self.request.request_id
    }

    pub fn plan(&self) -> &PhysicalPlan {
        &self.request.plan
    }

    /// Whether the task's execution deadline has passed. Already-ordered work
    /// has no execution deadline and never expires.
    pub fn is_expired(&self) -> bool {
        self.request
            .execution_deadline()
            .is_some_and(|deadline| std::time::Instant::now() > deadline)
    }
}

#[cfg(test)]
#[path = "task_tests.rs"]
mod tests;
