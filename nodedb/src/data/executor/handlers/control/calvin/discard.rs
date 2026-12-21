// SPDX-License-Identifier: BUSL-1.1

//! Discard a staged Calvin transaction.

use tracing::debug;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Discard a staged Calvin transaction.
    ///
    /// Removes the plans staged under `(epoch, position, vshard)` from the
    /// commit-pending buffer and fires nothing: no base mutation, no side
    /// effects. An absent key (already installed or dropped) is a no-op.
    pub(in crate::data::executor) fn execute_calvin_drop(
        &mut self,
        task: &ExecutionTask,
        epoch: u64,
        position: u32,
    ) -> Response {
        let vshard_id = task.request.vshard_id.as_u32();
        let dropped_session = self
            .calvin
            .stage_sessions
            .remove(&(epoch, position, vshard_id))
            .is_some();
        let existed = self
            .calvin
            .commit_pending
            .remove(&(epoch, position, vshard_id))
            .is_some()
            || dropped_session;
        // Discard the synthetic overlay entry alongside the raw plan buffer;
        // idempotent no-op if it was never staged or already removed.
        let cleanup = self.drop_calvin_synthetic_overlay(epoch, position, vshard_id);
        debug!(
            core = self.core_id,
            epoch, position, vshard_id, existed, "calvin drop: discarding staged commit"
        );
        match cleanup {
            Ok(()) => self.response_ok(task),
            Err(e) => self.response_error(task, e),
        }
    }
}

#[cfg(test)]
#[path = "discard_tests.rs"]
mod tests;
