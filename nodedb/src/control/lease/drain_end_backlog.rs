// SPDX-License-Identifier: BUSL-1.1

//! Drain ends that wait outside the release queue.
//!
//! A drain has no expiry, so a drain end must not depend on a queue slot. A
//! full queue hands the end to this set, and the releaser task drains it.
//!
//! The set is keyed by descriptor and owner. A second end of one drain adds
//! nothing, so the set holds at most one entry per drain this node abandoned.
//! That is the bound, and it is why a set replaces a larger queue.

use std::collections::HashSet;
use std::sync::Mutex;

use nodedb_cluster::{DescriptorId, DrainOwner};
use tokio::sync::Notify;

/// One drain to end.
pub(super) type DrainEnd = (DescriptorId, DrainOwner);

#[derive(Default)]
struct State {
    ends: HashSet<DrainEnd>,
    /// The releaser task swept the set for the last time.
    closed: bool,
}

/// The drain ends waiting for the releaser task.
#[derive(Default)]
pub(super) struct DrainEndBacklog {
    state: Mutex<State>,
    wake: Notify,
}

impl DrainEndBacklog {
    /// Keep `end` for the releaser task. `Err` returns it once the task swept
    /// the set for the last time: no task will propose it.
    pub(super) fn hold(&self, end: DrainEnd) -> Result<(), DrainEnd> {
        {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.closed {
                return Err(end);
            }
            state.ends.insert(end);
        }
        self.wake.notify_one();
        Ok(())
    }

    /// Every waiting end. The set is left empty.
    pub(super) fn take(&self) -> HashSet<DrainEnd> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        std::mem::take(&mut state.ends)
    }

    /// Every waiting end, and refuse later ones.
    pub(super) fn close(&self) -> HashSet<DrainEnd> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.closed = true;
        std::mem::take(&mut state.ends)
    }

    /// Resolves once an end was held since the last wake. Cancel-safe: a
    /// dropped wait loses no wake.
    pub(super) async fn woken(&self) {
        self.wake.notified().await;
    }
}

#[cfg(test)]
#[path = "drain_end_backlog_tests.rs"]
mod tests;
