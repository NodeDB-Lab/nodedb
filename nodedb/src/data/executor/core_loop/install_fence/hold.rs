// SPDX-License-Identifier: BUSL-1.1

//! The core's install fence: arm, hold, sweep, release.
//!
//! With no fence armed, each of these pays one `None` check and nothing
//! else:
//! - `hold_fenced`, once per task in `poll_one`
//! - `sweep_fence_waiters`, once per tick, after its fail-stop check
//! - `poll_write_batch`, once per batch attempt
//! - `pending_count`
//! - the waiter fallback of `execute_cancel`, when the target is not queued

use std::collections::{BTreeSet, VecDeque};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::RequestId;

use super::state::stream_of;
use super::{FenceKey, InstallFence, footprint};

impl CoreLoop {
    /// Hold back every task that touches `keys` until
    /// [`Self::release_install_fence`]. A fence already armed gains `keys`
    /// and keeps its waiters.
    pub(in crate::data::executor) fn arm_install_fence(&mut self, keys: BTreeSet<FenceKey>) {
        match self.install_fence.as_mut() {
            Some(fence) => fence.keys.extend(keys),
            None => self.install_fence = Some(InstallFence::new(keys)),
        }
    }

    /// Arm `keys`, and return each one the fence did not hold before.
    pub(in crate::data::executor) fn arm_install_keys_unheld(
        &mut self,
        keys: BTreeSet<FenceKey>,
    ) -> Vec<FenceKey> {
        match self.install_fence.as_mut() {
            Some(fence) => keys
                .into_iter()
                .filter(|key| fence.keys.insert(key.clone()))
                .collect(),
            None => {
                let unheld = keys.iter().cloned().collect();
                self.install_fence = Some(InstallFence::new(keys));
                unheld
            }
        }
    }

    /// Disarm the fence. Maintenance that came due while it was armed runs
    /// first, so back-to-back installs never starve it. Its waiters then
    /// return to the front of the queue in arrival order.
    pub(in crate::data::executor) fn release_install_fence(&mut self) {
        let Some(mut fence) = self.install_fence.take() else {
            return;
        };
        if fence.maintenance_owed && !self.fail_stop.is_stopped() {
            self.maybe_run_maintenance();
        }
        for task in fence.take_waiters().into_iter().rev() {
            self.task_queue.push_front(task);
        }
    }

    /// Record that maintenance came due while the fence is armed. A no-op
    /// with no fence armed.
    pub(in crate::data::executor) fn owe_maintenance(&mut self) {
        if let Some(fence) = self.install_fence.as_mut() {
            fence.maintenance_owed = true;
        }
    }

    /// Note an install at `lsn` that holds events. Until the fence releases,
    /// a heartbeat publishes below the lowest such LSN, so no consumer sees
    /// a watermark past an event still to come. A no-op with no fence armed.
    pub(in crate::data::executor) fn hold_event_floor(&mut self, lsn: u64) {
        if let Some(fence) = self.install_fence.as_mut() {
            fence.event_floor = Some(fence.event_floor.map_or(lsn, |floor| floor.min(lsn)));
        }
    }

    /// The LSN a heartbeat publishes: the watermark clamped to the outcome
    /// floor, and capped below the lowest LSN of an install that holds
    /// events. The floor is the node's current one when boot shared it, so
    /// the heartbeat of a core that receives no request still advances.
    pub(in crate::data::executor) fn heartbeat_lsn(&self) -> crate::types::Lsn {
        let read = self.floors.applied_prefix.outcome_floor();
        let outcome_floor = self
            .events
            .outcome_floor
            .as_ref()
            .map_or(read, |shared| shared.floor().max(read));
        let base = self.watermark.as_u64().min(outcome_floor.as_u64());
        let floor = self
            .install_fence
            .as_ref()
            .and_then(|fence| fence.event_floor);
        match floor {
            Some(lsn) => crate::types::Lsn::new(base.min(lsn.saturating_sub(1))),
            None => crate::types::Lsn::new(base),
        }
    }

    /// Whether an install fence is armed.
    pub(crate) fn has_install_fence(&self) -> bool {
        self.install_fence.is_some()
    }

    /// Hold `task` when the armed fence stops it. Returns the task when it
    /// proceeds. The footprint, the stream check and the registry lookups
    /// run only while a fence is armed. The waiter keeps the footprint it
    /// was held by, so a registry change while it waits never changes what
    /// it holds.
    pub(in crate::data::executor) fn hold_fenced(
        &mut self,
        task: ExecutionTask,
    ) -> Option<ExecutionTask> {
        if self.install_fence.is_none() {
            return Some(task);
        }
        let footprint = footprint(&task, &*self);
        let Some(fence) = self.install_fence.as_mut() else {
            return Some(task);
        };
        if fence.admits_task(&footprint, stream_of(&task.request)) {
            return Some(task);
        }
        fence.hold(task, footprint);
        None
    }

    /// Answer every waiter past its deadline through the expiry path, and
    /// refuse every waiter of a fail-stopped core. Returns how many tasks
    /// answered.
    pub(in crate::data::executor) fn sweep_fence_waiters(&mut self) -> usize {
        if self.fail_stop.is_stopped() {
            if self.fence_waiter_count() == 0 {
                return 0;
            }
            return self.refuse_queued_while_stopped();
        }
        let Some(fence) = self.install_fence.as_mut() else {
            return 0;
        };
        let expired = fence.take_expired();
        let answered = expired.len();
        for task in expired {
            self.run_task(task);
        }
        answered
    }

    /// Remove the waiter of `request_id`. Returns whether one waited.
    pub(in crate::data::executor) fn remove_fence_waiter(&mut self, request_id: RequestId) -> bool {
        self.install_fence
            .as_mut()
            .is_some_and(|fence| fence.remove_waiter(request_id))
    }

    /// Take every waiter, in arrival order. The fence stays armed.
    pub(crate) fn take_fence_waiters(&mut self) -> VecDeque<ExecutionTask> {
        self.install_fence
            .as_mut()
            .map(InstallFence::take_waiters)
            .unwrap_or_default()
    }

    /// How many tasks wait behind the fence.
    pub(in crate::data::executor) fn fence_waiter_count(&self) -> usize {
        self.install_fence
            .as_ref()
            .map_or(0, |fence| fence.waiting.len())
    }
}

#[cfg(test)]
#[path = "hold_tests.rs"]
mod tests;
