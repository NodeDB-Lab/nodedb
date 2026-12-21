// SPDX-License-Identifier: BUSL-1.1

//! Intake gate for the Calvin scheduler.
//!
//! The scheduler takes new sequenced input only while it can make progress.
//! The gate closes for good once the scheduler halts (see [`super::halt`]).
//! It closes while a capacity-refused dispatch waits for re-send, or while
//! the in-flight backlog sits at [`SchedulerConfig::max_inflight_backlog`].
//! A closed gate disables the run loop's receiver arm and skips the catch-up
//! drain. Completions, verdicts, read results, promotions, and capacity
//! wakeups stay active, because they drain the backlog.
//!
//! Input left unread fills the bounded fan-out channel. The sequencer apply
//! path then drops the next input and arms catch-up for this vShard, and the
//! drain replays it from the committed log once the gate opens.
//!
//! A gate closed by the backlog bound keeps one lane open: the parts of a
//! txn waiting for them, and the releases a blocked txn waits on, still
//! reach the scheduler. See [`super::parts_lane`].
//!
//! The gate changes only when inputs are read, never the order they are
//! processed in, so replicas stay deterministic.
//!
//! [`SchedulerConfig::max_inflight_backlog`]: super::super::config::SchedulerConfig::max_inflight_backlog

use tracing::debug;

use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::metrics::intake_closure_reason;

/// Why the intake gate is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) enum IntakeClosure {
    /// The scheduler halted on a txn it cannot mark applied.
    ApplyHalted,
    /// A capacity-refused dispatch waits in the deferred FIFO.
    DeferredDispatch,
    /// The in-flight backlog is at its bound, and some of it progresses
    /// without new input.
    BacklogFull,
    /// A sequenced txn waits for this node's metadata apply to reach the
    /// catalog its coordinator planned it against. Later input waits behind
    /// it, so the processing order stays the log order.
    MetadataCatchUp,
}

impl IntakeClosure {
    /// The `nodedb_calvin_intake_gate_closed_total` reason index.
    fn metric_reason(self) -> usize {
        match self {
            Self::ApplyHalted => intake_closure_reason::APPLY_HALTED,
            Self::DeferredDispatch => intake_closure_reason::DEFERRED_DISPATCH,
            Self::BacklogFull => intake_closure_reason::BACKLOG_FULL,
            Self::MetadataCatchUp => intake_closure_reason::METADATA_CATCH_UP,
        }
    }
}

/// Last observed intake gate state, kept to detect transitions.
#[derive(Debug, Default)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct IntakeGate {
    closed: Option<IntakeClosure>,
}

impl Scheduler {
    /// Pending, blocked, dependent-barrier, and parts-awaiting txns.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn inflight_backlog(
        &self,
    ) -> usize {
        self.pending.len()
            + self.blocked.len()
            + self.dependent_barrier.len()
            + self.parts.awaiting_len()
    }

    /// Why intake must stay closed, or `None` when the gate is open.
    ///
    /// The backlog bound applies only while a pending txn or a dependent
    /// barrier exists. Those finish on executor responses, verdicts, and read
    /// results. A backlog of blocked txns alone can wait on a reservation
    /// release, which arrives as input, so it keeps the gate open.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn intake_closure(
        &self,
    ) -> Option<IntakeClosure> {
        if self.is_apply_halted() {
            return Some(IntakeClosure::ApplyHalted);
        }
        if self.has_deferred_dispatch() {
            return Some(IntakeClosure::DeferredDispatch);
        }
        if self.metadata_hold.is_some() {
            return Some(IntakeClosure::MetadataCatchUp);
        }
        // A multi-part txn waiting for its parts finishes on input too. The
        // closed gate still lets its parts through, on the backlog lane (see
        // `super::parts_lane`), so the backlog stays bounded and it drains.
        let drains_behind_the_gate = !self.pending.is_empty()
            || !self.dependent_barrier.is_empty()
            || self.parts.awaiting_len() > 0;
        if drains_behind_the_gate && self.inflight_backlog() >= self.config.max_inflight_backlog {
            return Some(IntakeClosure::BacklogFull);
        }
        None
    }

    /// Re-evaluate the intake gate and return whether it is open.
    ///
    /// Publishes the backlog gauge on every call. Logs each transition at
    /// debug, and counts each open-to-closed transition by reason.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn refresh_intake_gate(
        &mut self,
    ) -> bool {
        let backlog = self.inflight_backlog();
        let closure = self.intake_closure();
        self.metrics.set_intake_backlog(backlog);
        let previous = self.intake.closed;
        if closure == previous {
            return closure.is_none();
        }
        match closure {
            Some(reason) => {
                if previous.is_none() {
                    self.metrics
                        .record_intake_gate_closed(reason.metric_reason());
                }
                debug!(
                    vshard_id = self.vshard_id,
                    ?reason,
                    backlog,
                    deferred = self.deferred_dispatch_len(),
                    "calvin scheduler: intake gate closed"
                );
            }
            None => {
                debug!(
                    vshard_id = self.vshard_id,
                    backlog, "calvin scheduler: intake gate opened"
                );
            }
        }
        self.metrics.set_intake_gate_closed(closure.is_some());
        self.intake.closed = closure;
        closure.is_none()
    }
}

#[cfg(test)]
#[path = "intake_tests.rs"]
mod tests;
