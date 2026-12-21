// SPDX-License-Identifier: BUSL-1.1

//! Keeps an entry a snapshot install covers off the Data Plane.
//!
//! Entries wait in the apply channel and the group lanes after the Raft tick
//! handed them off. A snapshot can install for the group meanwhile. Each
//! entry therefore takes the group's apply gate before it starts, and is
//! skipped when the gate reports an installed snapshot at or above its index.
//! The permit is held until the entry's write reached its core. An install
//! waits for it, so a core always receives the write before the restore.

use std::future::Future;
use std::pin::Pin;

use nodedb_cluster::{ApplyPermit, GroupApplyGates};

/// Whether an entry can start.
pub(super) enum EntryAdmission {
    /// Start the entry. The permit, when gates are wired, must be held until
    /// the entry's write reached its core.
    Start(Option<ApplyPermit>),
    /// An installed snapshot already holds the entry's effects: the entry is
    /// at or below the snapshot's Raft index.
    Covered,
    /// An installed snapshot holds the entry's effects: the entry is above
    /// the snapshot's Raft index and at or below the applied index the
    /// snapshot was cut at.
    CoveredByCut,
    /// An install holds or awaits the gate. Retry once it releases.
    Installing,
}

/// An entry's admission and the gate state it read.
pub(super) struct Admission {
    pub decision: EntryAdmission,
    /// The highest snapshot index an install adopted for the group, read
    /// under the gate. `0` with no gates, or while an install holds the gate.
    pub installed_through: u64,
}

/// Admit entry `log_index` of `group_id`. `gates` is `None` before
/// `start_raft` installs them, when no snapshot installs. `covered_through`
/// is the cut of the last snapshot this node installed for the group.
pub(super) fn admit_entry(
    gates: Option<&GroupApplyGates>,
    group_id: u64,
    log_index: u64,
    covered_through: u64,
) -> Admission {
    let (permit, installed_through) = match gates {
        None => (None, 0),
        Some(gates) => match gates.try_apply(group_id) {
            None => {
                return Admission {
                    decision: EntryAdmission::Installing,
                    installed_through: 0,
                };
            }
            Some(permit) => {
                let installed_through = permit.installed_through();
                if log_index <= installed_through {
                    return Admission {
                        decision: EntryAdmission::Covered,
                        installed_through,
                    };
                }
                (Some(permit), installed_through)
            }
        },
    };
    let decision = if log_index <= covered_through {
        EntryAdmission::CoveredByCut
    } else {
        EntryAdmission::Start(permit)
    };
    Admission {
        decision,
        installed_through,
    }
}

/// `work`, holding `permit` until it completes.
pub(super) fn hold_permit<'a, T: 'a>(
    permit: Option<ApplyPermit>,
    work: Pin<Box<dyn Future<Output = T> + Send + 'a>>,
) -> Pin<Box<dyn Future<Output = T> + Send + 'a>> {
    match permit {
        None => work,
        Some(permit) => Box::pin(async move {
            let output = work.await;
            drop(permit);
            output
        }),
    }
}

#[cfg(test)]
#[path = "snapshot_gate_tests.rs"]
mod tests;
