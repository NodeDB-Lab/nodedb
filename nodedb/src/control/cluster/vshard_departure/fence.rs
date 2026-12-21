// SPDX-License-Identifier: BUSL-1.1

//! The per-vShard fence between a departure purge and a data-group install.
//!
//! A purge removes this node's data of every vShard outside the residency it
//! read: rows homed on a departed vShard, and edges with no endpoint home in
//! that residency. An install writes the data of its group's vShards. On a
//! vShard both touch, the install lands after the purge:
//!
//! - A purge starts only while no install of a vShard outside its residency
//!   runs. It holds the fence until every core answered.
//! - An install of a vShard outside the running purge's residency waits for
//!   the purge to end. An install of a resident vShard never waits: the
//!   purge keeps every record a resident vShard homes.
//!
//! A purge that fails or reaches its deadline ends its hold with a core still
//! able to run it. An install that starts then lands after that core's purge
//! all the same. Both requests take `DatabaseId::DEFAULT` and
//! `Priority::Normal`, so they keep their dispatch order on the core's queues,
//! the core runs a purge whole, and a purge that was queued past its deadline
//! never starts.
//!
//! The purge takes the fence under the `MultiRaft` lock, at the residency
//! read. A group installs here only once it mounts, so a group that mounts
//! after that read installs after the purge.
//!
//! The fence lives in memory only. A crash ends the purge and the install
//! together. Boot recovery completes an interrupted install before the first
//! departure pass runs, and that pass hosts the vShards of every mounted
//! group again, so it purges none of them.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard};

use tokio::sync::Notify;

/// The fence one node's purges and installs share.
#[derive(Debug, Default)]
pub struct DepartureFence {
    state: Mutex<FenceState>,
    /// Woken when a purge ends.
    purge_ended: Notify,
}

#[derive(Debug, Default)]
struct FenceState {
    /// The residency the running purge read. `None` while no purge runs.
    purge: Option<BTreeSet<u32>>,
    /// The installs running for each vShard.
    installing: HashMap<u32, usize>,
}

impl FenceState {
    /// Whether an install of `vshards` conflicts with the running purge.
    fn purge_blocks(&self, vshards: &HashSet<u32>) -> bool {
        self.purge
            .as_ref()
            .is_some_and(|resident| vshards.iter().any(|v| !resident.contains(v)))
    }
}

/// The running purge's hold on the fence. Dropping it ends the purge.
#[derive(Debug)]
#[must_use = "the purge holds the fence only while its guard lives"]
pub struct PurgeGuard<'a> {
    fence: &'a DepartureFence,
}

/// A running install's hold on the fence. Dropping it ends the install.
#[derive(Debug)]
#[must_use = "the install holds the fence only while its guard lives"]
pub struct InstallGuard<'a> {
    fence: &'a DepartureFence,
    vshards: Vec<u32>,
}

impl DepartureFence {
    fn state(&self) -> MutexGuard<'_, FenceState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Start a purge of every vShard outside `resident`. `None` while an
    /// install of such a vShard runs, or while another purge runs.
    pub fn try_purge(&self, resident: &BTreeSet<u32>) -> Option<PurgeGuard<'_>> {
        let mut state = self.state();
        let installing_outside = state
            .installing
            .keys()
            .any(|vshard_id| !resident.contains(vshard_id));
        if state.purge.is_some() || installing_outside {
            return None;
        }
        state.purge = Some(resident.clone());
        Some(PurgeGuard { fence: self })
    }

    /// Start an install of `vshards`, once no running purge removes data of
    /// any of them.
    pub async fn begin_install(&self, vshards: &HashSet<u32>) -> InstallGuard<'_> {
        loop {
            let ended = self.purge_ended.notified();
            tokio::pin!(ended);
            // Registered before the check, so a purge that ends after it
            // wakes this wait.
            ended.as_mut().enable();
            {
                let mut state = self.state();
                if !state.purge_blocks(vshards) {
                    for &vshard_id in vshards {
                        *state.installing.entry(vshard_id).or_default() += 1;
                    }
                    return InstallGuard {
                        fence: self,
                        vshards: vshards.iter().copied().collect(),
                    };
                }
            }
            ended.await;
        }
    }
}

impl Drop for PurgeGuard<'_> {
    fn drop(&mut self) {
        self.fence.state().purge = None;
        self.fence.purge_ended.notify_waiters();
    }
}

impl Drop for InstallGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.fence.state();
        for vshard_id in &self.vshards {
            if let Some(count) = state.installing.get_mut(vshard_id) {
                *count -= 1;
                if *count == 0 {
                    state.installing.remove(vshard_id);
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "fence_tests.rs"]
mod tests;
