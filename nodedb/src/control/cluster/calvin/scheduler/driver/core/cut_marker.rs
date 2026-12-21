// SPDX-License-Identifier: BUSL-1.1

//! A backup's cut marker on this vShard's scheduler.
//!
//! The scheduler reports a marker to the node's cut registry once every
//! transaction delivered before it finished: installed from its stamped
//! redo, or ended with no log entry. The backup waiting on the marker then
//! snapshots a vShard that holds every one of them. Every transaction
//! delivered after the marker records a commit HLC above the marker's
//! watermark, so a restore of that backup refuses it. The data-group apply
//! raises the tenant's write mark from the redo entry's commit HLC.
//!
//! A marker that carries a barrier orders the data groups too (see
//! [`crate::control::backup::cut_order`]). The scheduler holds the redo of
//! every transaction delivered after it until this node applied the cut's
//! barrier in the vShard's group, or the cut's window closed. It starts the
//! node's driver of the cut, which places the barrier while this node leads
//! the group.

use std::sync::Arc;

use nodedb_cluster::calvin::CutBarrierWire;

use super::scheduler::Scheduler;
use crate::control::backup::cut_order::driver::ensure_driver;
use crate::control::backup::cut_order::{CutWindow, OrderedCut};
use crate::control::state::SharedState;

impl Scheduler {
    /// Receive a backup's cut marker carrying `hlc`, in input order. A
    /// `barrier` orders the cut's barriers with the marker.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn receive_cut_marker(
        &mut self,
        hlc: u64,
        restore_point: u64,
        barrier: Option<Arc<CutBarrierWire>>,
    ) {
        let highest_seen = self.applied.highest_seen_epoch();
        if let Some(barrier) = barrier {
            self.hold_for_cut(
                OrderedCut::from_marker(hlc, restore_point, &barrier),
                highest_seen,
            );
        }
        // The sequencer records the marker's epoch instant before it delivers
        // the marker. A marker the registry no longer keeps has none: its
        // floor then stays apart from the others until a later marker folds.
        let instant = self.shared.calvin.cuts.instant(hlc).flatten();
        if self.cut_floors.receive(hlc, highest_seen, instant) {
            self.shared.calvin.cuts.note_passed(self.vshard_id, hlc);
        }
        self.report_passed_cuts();
    }

    /// Report every marker whose earlier transactions all finished, and fold
    /// the markers every later epoch is above.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn report_passed_cuts(
        &mut self,
    ) {
        let applied = &self.applied;
        let passed = self
            .cut_floors
            .take_passed(|through| applied.is_fully_applied_through(through));
        for hlc in passed {
            self.shared.calvin.cuts.note_passed(self.vshard_id, hlc);
        }
        self.cut_floors.fold(self.applied.fully_applied_epoch());
    }

    /// Hold the redo of every transaction after the marker of `cut`, which
    /// arrived after epochs up to `through`, and start the cut's driver.
    fn hold_for_cut(&mut self, cut: OrderedCut, through: Option<u64>) {
        if window_closed(&self.shared, &cut) {
            // A marker this scheduler receives again after a restart, long
            // after its cut ended. Its cut placed every barrier it ever will.
            return;
        }
        if self.cut_holds.receive(cut.clone(), through) {
            ensure_driver(&self.shared, &cut);
        }
    }

    /// Whether the redo of a transaction of `epoch` waits for an ordered
    /// cut's barrier.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn held_for_cut(
        &self,
        epoch: u64,
    ) -> bool {
        self.cut_holds.holds(epoch)
    }

    /// End the hold of every cut whose barrier this node applied in the
    /// vShard's group, or whose window closed. Start the driver again of a
    /// cut still held whose driver stopped. Returns whether a hold ended: the
    /// held redo can then be proposed.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn release_cut_holds(
        &mut self,
    ) -> bool {
        if self.cut_holds.is_empty() {
            return false;
        }
        let group_id = self.data_group();
        let shared = Arc::clone(&self.shared);
        let vshard_id = self.vshard_id;
        let ended = self.cut_holds.end(|cut| {
            let applied = group_id.is_some_and(|group_id| {
                shared
                    .calvin
                    .cut_barriers
                    .applied(cut.key(), group_id)
                    .is_some()
            });
            if applied {
                return true;
            }
            let closed = window_closed(&shared, cut);
            if closed {
                tracing::warn!(
                    vshard_id,
                    ?group_id,
                    hlc = cut.hlc,
                    "calvin scheduler: a cut's window closed before its barrier applied here; \
                     releasing the redo held for it"
                );
            }
            closed
        });
        for cut in self.cut_holds.cuts() {
            // no-determinism: the window bounds only when this node proposes.
            if shared.hlc_clock.now().wall_ns <= CutWindow::on(&shared, cut.hlc).propose_until {
                ensure_driver(&shared, cut);
            }
        }
        ended
    }

    /// The data group that homes this vShard.
    fn data_group(&self) -> Option<u64> {
        let mr = self.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
        mr.routing()
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .group_for_vshard(self.vshard_id)
            .ok()
    }
}

/// Whether `cut`'s hold window closed on `state`'s clock.
///
/// no-determinism: the window bounds only how long this node holds redo.
/// Every replica installs the redo at its place in the log.
fn window_closed(state: &SharedState, cut: &OrderedCut) -> bool {
    state.hlc_clock.now().wall_ns > CutWindow::on(state, cut.hlc).hold_until
}

#[cfg(test)]
#[path = "cut_marker_tests.rs"]
mod tests;
