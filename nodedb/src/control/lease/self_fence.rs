// SPDX-License-Identifier: BUSL-1.1

//! Holder-side lease fence.
//!
//! A holder refuses its cached lease once its last metadata-leader contact is
//! older than [`LEASE_SELF_FENCE_WINDOW`]. Other nodes release a SWIM-Dead
//! holder's leases only after that window, plus the clock-skew margin, has
//! passed. So a live holder that SWIM misjudges has stopped using its lease
//! before anyone else treats the lease as gone.
//!
//! A replica behind the leader's commit index also fails the check. It can lack
//! a release or drain the leader already committed.
//!
//! The fence covers only the cached fast path. A refused holder re-acquires
//! through a fresh raft grant, which proves leader contact again.

use nodedb_cluster::{LEASE_SELF_FENCE_WINDOW, METADATA_GROUP_ID};

use crate::control::state::SharedState;

/// Whether this node must not reuse a cached descriptor lease now.
///
/// `start_raft` installs the raft read gate. Before it runs no metadata group
/// exists to drain or release this node's leases, so the node never fences.
pub(crate) fn lease_use_is_fenced(shared: &SharedState) -> bool {
    match shared.raft_read_gate.get() {
        Some(gate) => !gate.within_staleness_bound(
            METADATA_GROUP_ID,
            LEASE_SELF_FENCE_WINDOW,
            shared.applied_index_watcher(METADATA_GROUP_ID).current(),
        ),
        None => false,
    }
}

#[cfg(test)]
#[path = "self_fence_tests.rs"]
mod tests;
