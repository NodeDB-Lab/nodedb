// SPDX-License-Identifier: BUSL-1.1

//! Per-group state the apply loop keeps across batches: the highest index it
//! applied, to report a second apply of a committed entry, and the cut
//! floors, which raise the commit HLC of every entry after a cut barrier.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::control::pitr::restore_point::RecordedCuts;

/// Per-group apply state.
#[derive(Debug, Default)]
pub(super) struct GroupWatch {
    highest_applied: HashMap<u64, u64>,
    /// Per group, barrier log index to the lowest commit HLC an entry after
    /// that barrier records: one above the barrier's watermark.
    cut_floors: HashMap<u64, BTreeMap<u64, u64>>,
    /// The cut barriers this loop never applied: those of an earlier node
    /// life, and those a snapshot install carried.
    recorded: Arc<RecordedCuts>,
    /// The generation of `recorded` merged into `cut_floors`.
    merged: u64,
}

impl GroupWatch {
    /// A watch that knows the cuts of `recorded`: the entries it applies
    /// after one of them record above it, as on every other replica.
    pub(super) fn with_cuts(recorded: Arc<RecordedCuts>) -> Self {
        let mut watch = Self {
            recorded,
            ..Self::default()
        };
        watch.merge_recorded();
        watch
    }

    /// Note that the apply loop applies `(group_id, log_index)`. Reports an
    /// index at or below one it already applied as a second apply.
    pub(super) fn note_apply(&mut self, group_id: u64, log_index: u64) {
        self.merge_recorded();
        let highest = self.highest_applied.entry(group_id).or_insert(0);
        if log_index <= *highest {
            crate::diag::raft_entry_reapplied(group_id, log_index, *highest);
            return;
        }
        *highest = log_index;
        self.fold_cuts_below(group_id, log_index);
    }

    /// Raise `group_id`'s floor above the watermark `cut_hlc` of the cut
    /// barrier at `barrier_index`.
    pub(super) fn raise_cut(&mut self, group_id: u64, barrier_index: u64, cut_hlc: u64) {
        let floor = self
            .cut_floors
            .entry(group_id)
            .or_default()
            .entry(barrier_index)
            .or_insert(0);
        *floor = (*floor).max(cut_hlc.saturating_add(1));
    }

    /// The commit HLC the entry of `group_id` at `log_index` stamped
    /// `write_hlc` records.
    ///
    /// An entry the log places after a cut barrier records at least the cut
    /// floor, however early its proposer stamped it: the cut did not contain
    /// it, so a restore of that cut refuses it. `0` means the entry carries no
    /// stamp; its apply stamps its own append, which already follows every
    /// barrier before it.
    pub(super) fn commit_hlc(&self, group_id: u64, log_index: u64, write_hlc: u64) -> u64 {
        if write_hlc == 0 {
            return 0;
        }
        let floor = self
            .cut_floors
            .get(&group_id)
            .and_then(|floors| floors.range(..log_index).map(|(_, floor)| *floor).max());
        // A cut recorded since the last merge binds this entry too.
        let unmerged = (self.recorded.generation() != self.merged)
            .then(|| self.recorded.watermark_below(group_id, log_index))
            .flatten()
            .map(|watermark| watermark.saturating_add(1));
        floor
            .into_iter()
            .chain(unmerged)
            .max()
            .map_or(write_hlc, |floor| write_hlc.max(floor))
    }

    /// Merge the cuts `recorded` holds once its generation moved.
    fn merge_recorded(&mut self) {
        let generation = self.recorded.generation();
        if generation == self.merged {
            return;
        }
        for cut in self.recorded.all() {
            self.raise_cut(cut.group_id, cut.barrier_index, cut.hlc);
        }
        self.merged = generation;
    }

    /// Fold every barrier below `log_index` into the highest of them: entries
    /// apply in log order, so no later entry sits between two of them.
    fn fold_cuts_below(&mut self, group_id: u64, log_index: u64) {
        let Some(floors) = self.cut_floors.get_mut(&group_id) else {
            return;
        };
        let below: Vec<(u64, u64)> = floors.range(..log_index).map(|(i, f)| (*i, *f)).collect();
        let Some(&(last_index, _)) = below.last() else {
            return;
        };
        if below.len() < 2 {
            return;
        }
        let folded = below.iter().map(|(_, floor)| *floor).max().unwrap_or(0);
        for (index, _) in &below {
            floors.remove(index);
        }
        floors.insert(last_index, folded);
    }
}

#[cfg(test)]
#[path = "group_watch_tests.rs"]
mod tests;
