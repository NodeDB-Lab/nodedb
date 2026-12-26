// SPDX-License-Identifier: BUSL-1.1

//! Fail-stop of a core whose state is unknown.
//!
//! A core's state is unknown when a rollback fails part way, or when a
//! committed record installed and the work after its install failed: a
//! memtable flush that drained rows, a vector seal, or a truncate's removal.
//! A core also stops when a logged record's resolved rows cannot all land
//! on it: storing part of them diverges it from its peers.
//! Restart replay rebuilds the state from the WAL. Replay itself stops a core
//! that meets a committed record it cannot apply, and boot then refuses to
//! start.
//! Until then the core must not serve the state it holds.
//!
//! The first cause wins. It logs one ERROR, files one recorder report,
//! records the node-wide marker that
//! `/healthz`, the native `STATUS` and the `nodedb_data_plane_core_fail_stopped`
//! gauge read, and latches the core. A latched core refuses every request it
//! dequeues with `CoreFailStopped`: it applied nothing, so the funnel
//! cancels the request's record and another replica or a restart serves it.
//! A Calvin scheduler reads the code and halts instead of voting.
//! The latch never clears.

use redb::WriteTransaction;
use tracing::{error, warn};

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::control::metrics::CoreFailStopReport;
use crate::data::executor::task::ExecutionTask;

use super::CoreLoop;

/// Why a core fail-stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum FailStopCause {
    /// A rollback of an undo log failed part way.
    RollbackFailed,
    /// A committed record installed, and the settle owed after its install
    /// failed. It cannot be rolled back.
    PostInstallFailed,
    /// A logged record's resolved rows cannot all land on this node. Every
    /// other node stores them, so skipping one diverges this node.
    CommittedRowUnfit,
    /// Restart replay met a committed record it cannot apply. The state past
    /// it has a hole, so replay stops there.
    ReplayRecordUnapplied,
    /// A journalled write's write set cannot be stored beside its
    /// effects, so a crash cannot settle its record group.
    WriteSetUnpersisted,
    /// A CRDT write's row landed in the sparse store, and the write itself
    /// then failed on the CRDT document or left another row than predicted.
    /// The projection is ahead of the document.
    CrdtWriteAfterProjection,
    /// A durable store that recovery reads before replay cannot be read.
    /// Replay without it applies the record wrongly.
    StoreUnreadable,
    /// A journalled task's held events cannot be spilled or read back, so
    /// the events its durable writes owe cannot all leave.
    HeldEventsUnkept,
    /// A batched install's durable progress cannot be stored or dropped, so
    /// a crash cannot complete its record.
    InstallProgressUnpersisted,
    /// A batched install's cursor names no record the WAL holds. Its durable
    /// effects have no record to complete them.
    InstallCursorOrphaned,
    /// A task's journal window left or returned to the core with a commit
    /// unpersisted or another window open. One task's durability or events
    /// would land in another's window.
    JournalWindowLeaked,
    /// A slice of a parked batched install panicked outside its arms. What
    /// the slice changed is unknown.
    InstallPanicked,
    /// Boot could not judge a committed record with no outcome: its validate
    /// failed for a reason of this node, not of the record. Applying or
    /// cancelling the record would decide it without a verdict.
    BootJudgeUnreadable,
}

impl FailStopCause {
    fn label(self) -> &'static str {
        match self {
            Self::RollbackFailed => "rollback_failed",
            Self::PostInstallFailed => "post_install_failed",
            Self::CommittedRowUnfit => "committed_row_unfit",
            Self::ReplayRecordUnapplied => "replay_record_unapplied",
            Self::WriteSetUnpersisted => "write_set_unpersisted",
            Self::CrdtWriteAfterProjection => "crdt_write_after_projection",
            Self::StoreUnreadable => "store_unreadable",
            Self::HeldEventsUnkept => "held_events_unkept",
            Self::InstallProgressUnpersisted => "install_progress_unpersisted",
            Self::InstallCursorOrphaned => "install_cursor_orphaned",
            Self::JournalWindowLeaked => "journal_window_leaked",
            Self::InstallPanicked => "install_panicked",
            Self::BootJudgeUnreadable => "boot_judge_unreadable",
        }
    }
}

/// The fail-stop latch of one core. Never clears.
#[derive(Debug, Default)]
pub(in crate::data::executor) struct CoreFailStop {
    cause: Option<(FailStopCause, String)>,
}

impl CoreFailStop {
    pub(in crate::data::executor) fn is_stopped(&self) -> bool {
        self.cause.is_some()
    }

    /// The cause and detail of the stop, if the core stopped.
    pub(in crate::data::executor) fn cause(&self) -> Option<(FailStopCause, &str)> {
        self.cause
            .as_ref()
            .map(|(cause, detail)| (*cause, detail.as_str()))
    }
}

impl CoreLoop {
    /// Whether this core fail-stopped. A stopped core also publishes no
    /// checkpoint and runs no maintenance: an artifact of its state would
    /// carry that state past the restart that must rebuild it.
    pub(crate) fn is_fail_stopped(&self) -> bool {
        self.fail_stop.is_stopped()
    }

    /// Stop this core from serving: its state is unknown. Only the first
    /// cause is kept and reported.
    pub(in crate::data::executor) fn fail_stop_core(&mut self, cause: FailStopCause, detail: &str) {
        if self.fail_stop.is_stopped() {
            return;
        }
        error!(
            core = self.core_id,
            cause = cause.label(),
            detail,
            "data plane core fail-stopped: its state is unknown, and it refuses every \
             request until a restart rebuilds it from the WAL"
        );
        crate::diag::data_plane_core_fail_stopped(self.core_id, cause.label(), detail);
        if let Some(metrics) = &self.metrics {
            metrics.core_fail_stops.record(CoreFailStopReport {
                core_id: self.core_id,
                cause: cause.label(),
                detail: detail.to_string(),
            });
        }
        self.fail_stop.cause = Some((cause, detail.to_string()));
    }

    /// Commit a sparse-store transaction, or stop the core. A commit error
    /// leaves the outcome unknown: the rows can be durable or not.
    /// `failpoint` injects the error in a test.
    pub(in crate::data::executor) fn commit_or_stop(
        &mut self,
        txn: WriteTransaction,
        failpoint: &'static str,
    ) -> crate::Result<()> {
        #[cfg(feature = "failpoints")]
        let injected = crate::fail_point::eval_fail(crate::fail_point::FailScope::Any, failpoint);
        #[cfg(not(feature = "failpoints"))]
        let injected: Option<String> = {
            let _ = failpoint;
            None
        };
        let committed = match injected {
            Some(detail) => Err(detail),
            None => txn.commit().map_err(|e| e.to_string()),
        };
        let committed = committed.map_err(|detail| crate::Error::Storage {
            engine: "sparse".into(),
            detail,
        });
        committed.inspect_err(|e| {
            self.seal_journalled();
            self.fail_stop_core(
                FailStopCause::WriteSetUnpersisted,
                &format!("document commit outcome is unknown: {e}"),
            );
        })
    }

    /// Stop the core when a graph edge commit left its outcome unknown.
    /// Returns whether one did.
    pub(in crate::data::executor) fn stop_on_edge_commit_fault(&mut self) -> bool {
        let Some(detail) = self.edge_store.commit_fault() else {
            return false;
        };
        let detail = format!("edge commit outcome is unknown: {detail}");
        self.seal_journalled();
        self.fail_stop_core(FailStopCause::WriteSetUnpersisted, &detail);
        true
    }

    /// Fail-stop the core when `response` reports a failed rollback.
    pub(in crate::data::executor) fn fail_stop_on_rollback_failure(&mut self, response: &Response) {
        if let Some(code) = response.error_code.as_deref() {
            self.fail_stop_on_rollback_code(code);
        }
    }

    /// Fail-stop the core when `code` is `RollbackFailed`. The logged detail
    /// names the undo entry, the reverse write, and its typed cause.
    pub(in crate::data::executor) fn fail_stop_on_rollback_code(&mut self, code: &ErrorCode) {
        if let ErrorCode::RollbackFailed {
            entry_index,
            detail,
            cause,
        } = code
        {
            let detail = match cause {
                Some(cause) => format!("undo entry {entry_index}: {detail}; cause: {cause:?}"),
                None => format!("undo entry {entry_index}: {detail}"),
            };
            self.fail_stop_core(FailStopCause::RollbackFailed, &detail);
        }
    }

    /// Refuse every queued request of a fail-stopped core, and every request
    /// waiting behind its install fence. Returns how many were refused.
    pub(in crate::data::executor) fn refuse_queued_while_stopped(&mut self) -> usize {
        let Some((cause, _)) = self.fail_stop.cause() else {
            return 0;
        };
        let detail = format!(
            "core {} is fail-stopped ({}): its state is unknown until restart",
            self.core_id,
            cause.label()
        );
        // Waiters left the queue before every task still queued, so they
        // are refused first.
        let waiters = self.take_fence_waiters();
        let mut refused = waiters.len();
        for task in waiters {
            self.refuse_stopped(&task, &detail);
        }
        while let Some(task) = self.task_queue.pop_front() {
            self.refuse_stopped(&task, &detail);
            refused += 1;
        }
        refused
    }

    /// Answer `task` that this fail-stopped core never runs.
    fn refuse_stopped(&mut self, task: &ExecutionTask, detail: &str) {
        self.drop_journal_group(task.request_id().as_u64());
        let response = self.response_error(
            task,
            ErrorCode::CoreFailStopped {
                core_id: self.core_id,
                detail: detail.to_owned(),
            },
        );
        if let Err(e) = self
            .response_tx
            .try_push(BridgeResponse { inner: response })
        {
            warn!(core = self.core_id, error = %e, "failed to send a fail-stop refusal");
        }
    }
}

#[cfg(test)]
#[path = "fail_stop_tests.rs"]
mod tests;
