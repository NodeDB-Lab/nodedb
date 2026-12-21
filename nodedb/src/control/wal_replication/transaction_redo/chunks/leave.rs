// SPDX-License-Identifier: BUSL-1.1

//! Drop the streams of the data groups this node stops hosting.
//!
//! A node that leaves a group applies no later entry of it. No final entry,
//! abandon, or later term then closes the group's streams, so they close
//! here. Their floor holds release with them.
//!
//! A remount of the group resumes its old log, which can still name a
//! dropped stream. So each group that loses a stream owes a snapshot
//! install first (see [`super::owed`]). The debt is durable before any
//! floor hold releases: a checkpoint can truncate the stream's records once
//! the hold is gone.
//!
//! No WAL record marks the drop. A boot can rebuild a dropped stream from
//! its records, and the next membership pass drops it again.

use std::collections::BTreeSet;

use crate::control::security::catalog::SystemCatalog;

use super::store::RedoChunkStore;

impl RedoChunkStore {
    /// Drop every open and parked stream of a data group `hosted` rejects,
    /// once each such group owes a snapshot install in `catalog`. Returns
    /// how many open streams dropped.
    ///
    /// The caller holds the lock that orders group mounts, so a group that
    /// mounts concurrently keeps its streams, and a remount sees the debt.
    /// When the debt does not persist, every stream stays.
    pub fn drop_unhosted_groups(
        &self,
        hosted: impl Fn(u64) -> bool,
        catalog: &SystemCatalog,
    ) -> crate::Result<usize> {
        let leaving: BTreeSet<u64> = {
            let state = self.lock();
            state
                .streams
                .values()
                .map(|open| open.group_id)
                .chain(state.parked.iter().map(|parked| parked.group_id))
                .filter(|&group_id| !hosted(group_id))
                .collect()
        };
        if leaving.is_empty() {
            return Ok(0);
        }
        self.record_owed(catalog, &leaving)?;
        // A stream of a group outside `leaving` opened after the scan. It
        // drops on the next pass, once its group owes a snapshot.
        let drops = |group_id: u64| leaving.contains(&group_id) && !hosted(group_id);
        let (dropped, released) = {
            let mut state = self.lock();
            let streams = std::mem::take(&mut state.streams);
            let (dropped, kept): (Vec<_>, Vec<_>) = streams
                .into_iter()
                .partition(|(_, open)| drops(open.group_id));
            state.streams = kept.into_iter().collect();
            let parked = std::mem::take(&mut state.parked);
            let (released, kept): (Vec<_>, Vec<_>) = parked
                .into_iter()
                .partition(|parked| drops(parked.group_id));
            state.parked = kept;
            self.note_open(&state);
            (dropped, released)
        };
        let count = dropped.len();
        // The floor holds release outside the store lock.
        drop(dropped);
        drop(released);
        Ok(count)
    }
}

#[cfg(test)]
#[path = "leave_tests.rs"]
mod tests;
