// SPDX-License-Identifier: BUSL-1.1

//! The events a journalled task holds until its write set is stored, in a
//! spool that spills past `[tuning.query] max_txn_overlay_bytes`.
//!
//! The spool spills into its own directory,
//! `data_dir/txn-spill/core-<core_id>/held-events-<n>/`. The path is built,
//! and the directory created, on the first spill. A held set that never
//! spilled allocates and touches no file. One that spilled removes its
//! directory when it drops: after its events were sent, or unsent when the
//! journal ends unhealthy.
//!
//! A spill that fails puts the set in a failed state for good: it drops
//! what it holds and every later event, and names the failure, so the
//! journal answers the task with an error.

use std::path::Path;

use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_dir};
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::event::WriteEvent;

use super::event_spool::EventSpool;

/// Where a held set spills, before its first spill names the directory.
#[derive(Debug, Clone, Copy)]
pub(in crate::data::executor) struct HeldSpillAt {
    pub core_id: usize,
    /// The `<n>` of `held-events-<n>`.
    pub number: u64,
    /// Hot bytes past which the set spills.
    pub threshold: usize,
}

/// The held events of the running journalled tasks. See the module doc.
pub(in crate::data::executor) struct HeldEvents {
    spool: EventSpool,
    at: HeldSpillAt,
    /// Pending lease until `space` is built on first spill.
    lease: Option<SpillLease>,
    /// `None` until the first spill.
    space: Option<SpillSpace>,
    /// The first spill error, as text. Set, it stays set.
    failure: Option<String>,
}

impl HeldEvents {
    /// An empty held set that spills as `at` names, tracked on `lease` (`enforce = false`).
    pub(in crate::data::executor) fn new(at: HeldSpillAt, lease: Option<SpillLease>) -> Self {
        Self {
            spool: EventSpool::default(),
            at,
            lease,
            space: None,
            failure: None,
        }
    }

    /// Hold `event`, spilling the held tail under `data_dir` once it passed
    /// the threshold. `Err` once, at the spill that fails: the set then
    /// drops what it holds, and every later event.
    pub(in crate::data::executor) fn push(
        &mut self,
        event: WriteEvent,
        data_dir: &Path,
    ) -> crate::Result<()> {
        if self.failure.is_some() {
            return Ok(());
        }
        self.spool.push(event);
        if self.spool.tail_bytes() <= self.at.threshold {
            return Ok(());
        }
        let spilled = self.spill(data_dir);
        if let Err(error) = &spilled {
            self.failure = Some(error.to_string());
            self.spool = EventSpool::default();
        }
        spilled
    }

    fn spill(&mut self, data_dir: &Path) -> crate::Result<()> {
        let at = self.at;
        let lease = &mut self.lease;
        let space = self.space.get_or_insert_with(|| {
            let dir = SpillKind::Txn
                .core_dir(data_dir, at.core_id)
                .join(format!("held-events-{}", at.number));
            match lease.take() {
                Some(lease) => SpillSpace::with_lease(dir, "held", at.threshold, lease),
                None => SpillSpace::new(dir, "held", at.threshold),
            }
        });
        self.spool.spill(space, "events")
    }

    /// The spill error that put the set in its failed state.
    pub(in crate::data::executor) fn failure(&self) -> Option<&str> {
        self.failure.as_deref()
    }

    /// Hand every held event to `send`, in hold order. A failed set sends
    /// nothing. The first event that does not read back stops the drain,
    /// and its error is returned.
    pub(in crate::data::executor) fn drain(
        &mut self,
        mut send: impl FnMut(WriteEvent),
    ) -> crate::Result<()> {
        if self.failure.is_some() {
            return Ok(());
        }
        let res = std::mem::take(&mut self.spool).drain(|event| {
            send(event);
            Ok(())
        });
        if let Some(space) = &mut self.space {
            space.release_all();
        }
        res
    }

    /// Events the spill file holds.
    #[cfg(test)]
    pub(in crate::data::executor) fn spilled_len(&self) -> u64 {
        self.spool.spilled_len()
    }

    /// The spill directory, once a spill named it.
    #[cfg(test)]
    pub(in crate::data::executor) fn dir(&self) -> Option<&Path> {
        self.space.as_ref().map(SpillSpace::dir)
    }
}

impl Drop for HeldEvents {
    fn drop(&mut self) {
        let Some(space) = &self.space else {
            return;
        };
        if !space.created() {
            return;
        }
        // A removal that fails files its own faultbox report, and the boot
        // sweep removes the directory at the next open.
        let _removed = remove_spill_dir(SpillKind::Txn, space.dir());
    }
}

#[cfg(test)]
#[path = "held_tests.rs"]
mod tests;
