// SPDX-License-Identifier: BUSL-1.1

//! The backup cut barriers a data-group snapshot carries.
//!
//! A cut barrier applied in a group is replicated state, yet a replica learns
//! of it only from the entry. A receiver never applies the entries a snapshot
//! covers, so the snapshot carries two things for them:
//!
//! - every barrier of a cut whose window is open, with its log index. A cut
//!   waiting on the receiver and a scheduler holding redo for the cut read it
//!   as applied.
//! - the group's durable cut floors. Every later entry records a commit HLC
//!   above them, on the receiver as on the builder.

use crate::Error;
use crate::control::backup::cut_order::{CutWindow, OrderedCut};
use crate::control::pitr::restore_point::{group_cut_floors, install_cut_floors};
use crate::control::state::SharedState;
use crate::types::{CoveredCutBarrier, CutFloor};

/// The cut barriers of `group_id` a snapshot through `cut_index` carries.
/// The caller holds the group's apply gate exclusive, so no barrier of the
/// group applies meanwhile, and every applied one sits at or below the cut.
pub fn capture_cut_barriers(
    shared: &SharedState,
    group_id: u64,
    cut_index: u64,
) -> Result<(Vec<CoveredCutBarrier>, Vec<CutFloor>), Error> {
    // no-determinism: the window bounds only which cuts still wait anywhere.
    let now = shared.hlc_clock.now().wall_ns;
    let barriers = shared
        .calvin
        .cut_barriers
        .applied_in_group(group_id)
        .into_iter()
        .filter(|(cut, log_index)| {
            *log_index <= cut_index && now <= CutWindow::on(shared, cut.hlc).hold_until
        })
        .map(|(cut, log_index)| cut.covered_at(log_index))
        .collect();
    let floors = group_cut_floors(shared, group_id, cut_index)?;
    Ok((barriers, floors))
}

/// Install the cut barriers a snapshot of `group_id` carried: the floors
/// first, durably, then each barrier as applied here, which wakes every
/// cut wait and every scheduler holding redo for it.
pub fn install_cut_barriers(
    shared: &SharedState,
    group_id: u64,
    barriers: &[CoveredCutBarrier],
    floors: &[CutFloor],
) -> crate::Result<()> {
    install_cut_floors(shared, group_id, floors)?;
    for barrier in barriers {
        shared.calvin.cut_barriers.note_applied(
            &OrderedCut::from_covered(barrier),
            group_id,
            barrier.log_index,
        );
    }
    Ok(())
}

#[cfg(test)]
#[path = "cut_barriers_tests.rs"]
mod tests;
