// SPDX-License-Identifier: BUSL-1.1

//! Cooperative deadline enforcement inside Data-Plane execution.
//!
//! The Control -> Data request envelope carries one execution deadline
//! ([`Request::execution_deadline`](crate::bridge::envelope::Request::execution_deadline)).
//! The core loop refuses a task that is already past it before execution
//! starts. This type carries the same deadline INTO execution, so a statement
//! that goes over while it runs stops at its next safe point instead of
//! running to completion. Already-ordered work has no execution deadline, and
//! this check never trips for it.
//!
//! The clock is [`Instant`], matching the envelope field. `Instant` is
//! monotonic, so an NTP step or a leap second cannot stretch or shrink a
//! running statement's budget. A wall clock can move backwards and would.
//!
//! Cost of a check: `Instant::now()` reads the kernel clock page through the
//! vDSO on Linux — tens of nanoseconds, no syscall. That is the same order as
//! decoding one small document, so a clock read on every row is measurable.
//! [`DeadlineCheck::expired`] reads the clock once per [`STRIDE`] calls and
//! costs a decrement plus a predictable branch on every other call. At the
//! stride below, a scan overshoots its deadline by at most the time 1024 rows
//! take, which stays far under the millisecond granularity a
//! `statement_timeout` is expressed in.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::bridge::envelope::ErrorCode;

use super::task::ExecutionTask;

/// Calls between two clock reads on the strided path.
const STRIDE: u32 = 1024;

/// Deadline stamped on a synthetic task built on a Data-Plane core: startup WAL
/// replay, and the internal sub-plans replay drives.
///
/// A literal is correct here, and the configured default is not reachable. A
/// Data-Plane core holds no `SharedState` handle — taking one would put
/// Control-Plane state inside the Data Plane — and there is no client session
/// to read a `statement_timeout` from. A statement budget would also be the
/// wrong shape: abandoning replay partway leaves engine state short of the WAL,
/// which is data loss rather than a cancelled query. The field exists on the
/// envelope, so replay fills it. Replay tasks are already ordered, so
/// [`Request::execution_deadline`](crate::bridge::envelope::Request::execution_deadline)
/// returns `None` for them and no check consults this value.
pub(in crate::data::executor) const REPLAY_DEADLINE: Duration = Duration::from_secs(60);

/// A task's deadline, checkable from a row loop.
///
/// `!Send` by construction (it holds [`Cell`]s), which is what the Data Plane
/// requires. Interior mutability lets an `Fn` predicate closure consult it.
pub(in crate::data::executor) struct DeadlineCheck {
    /// `None` for already-ordered work, which runs to completion.
    deadline: Option<Instant>,
    cancel_flag: Option<Arc<AtomicBool>>,
    countdown: Cell<u32>,
    tripped: Cell<bool>,
    cancelled_by_user: Cell<bool>,
}

impl DeadlineCheck {
    /// Take the execution deadline and optional cancel flag off the task.
    pub(in crate::data::executor) fn for_task(task: &ExecutionTask) -> Self {
        let already_ordered = matches!(
            task.request.admission,
            crate::bridge::envelope::Admission::Exempt(
                crate::bridge::envelope::ExemptReason::AlreadyOrdered
            )
        );
        Self {
            deadline: task.request.execution_deadline(),
            cancel_flag: if already_ordered {
                None
            } else {
                task.cancel_flag.clone()
            },
            // The first call reads the clock / flag: a task that entered
            // execution barely inside its deadline or already cancelled must
            // stop on its first row, not after a full stride.
            countdown: Cell::new(1),
            tripped: Cell::new(false),
            cancelled_by_user: Cell::new(false),
        }
    }

    /// A deadline check that never trips, for internal reference helpers and
    /// tests that have no request envelope.
    #[allow(dead_code)]
    pub(in crate::data::executor) fn none() -> Self {
        Self {
            deadline: None,
            cancel_flag: None,
            countdown: Cell::new(1),
            tripped: Cell::new(false),
            cancelled_by_user: Cell::new(false),
        }
    }

    /// Strided check for a row loop. Reads the clock once per [`STRIDE`] calls.
    pub(in crate::data::executor) fn expired(&self) -> bool {
        if self.tripped.get() {
            return true;
        }
        let remaining = self.countdown.get() - 1;
        if remaining > 0 {
            self.countdown.set(remaining);
            return false;
        }
        self.countdown.set(STRIDE);
        self.read_clock()
    }

    /// Unstrided check for a stage boundary — a completed fetch, a completed
    /// sort, one emitted chunk. These run once per stage, so the clock read is
    /// free relative to the stage itself.
    pub(in crate::data::executor) fn expired_now(&self) -> bool {
        if self.tripped.get() {
            return true;
        }
        self.read_clock()
    }

    /// Whether an earlier check already found the deadline passed or cancel flag set.
    /// Reads no clock, so a caller can ask after a scan returned without paying for it.
    pub(in crate::data::executor) fn tripped(&self) -> bool {
        self.tripped.get()
    }

    /// The Data-Plane error code corresponding to how this check tripped:
    /// [`ErrorCode::QueryCancelled`] for an explicit user cancel, or
    /// [`ErrorCode::DeadlineExceeded`] for a statement timeout.
    pub(in crate::data::executor) fn error_code(&self) -> ErrorCode {
        if self.cancelled_by_user.get() {
            ErrorCode::QueryCancelled
        } else {
            ErrorCode::DeadlineExceeded
        }
    }

    fn read_clock(&self) -> bool {
        if let Some(flag) = &self.cancel_flag
            && flag.load(Ordering::Relaxed)
        {
            self.cancelled_by_user.set(true);
            self.tripped.set(true);
            return true;
        }
        let Some(deadline) = self.deadline else {
            return false;
        };
        let over = Instant::now() > deadline;
        if over {
            self.tripped.set(true);
        }
        over
    }
}

#[cfg(test)]
#[path = "deadline_tests.rs"]
mod tests;
