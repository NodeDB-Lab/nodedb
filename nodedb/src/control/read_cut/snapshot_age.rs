// SPDX-License-Identifier: BUSL-1.1

//! The age limit of a transaction snapshot.
//!
//! A block reads every statement at its snapshot. Every version the block
//! can see stays until no open snapshot is below it, so an old snapshot
//! holds history back. A statement of a block whose snapshot is older than
//! `[tuning.network] txn_snapshot_max_age_secs` fails with SQLSTATE `40001`,
//! and the client retries the block at a fresh snapshot. The cleanup horizon
//! relies on this bound for a node it cannot reach (`SnapshotBoard`).

use std::time::Duration;

use crate::control::state::SharedState;

/// Refuse a statement of a block whose snapshot `cut` is older than the
/// node's snapshot age limit, with [`crate::Error::TxnSnapshotTooOld`].
/// Call it before each statement of the block runs.
pub fn check_snapshot_age(state: &SharedState, cut: i64) -> crate::Result<()> {
    let limit = Duration::from_secs(state.tuning.network.txn_snapshot_max_age_secs);
    snapshot_age_within(cut, nodedb_types::wall_now_ns_i64(), limit)
}

/// The longest any statement reads at one snapshot: the age limit, plus the
/// longest statement deadline, plus the clock skew bound. A snapshot older
/// than this serves no statement on any node.
pub fn snapshot_max_hold(state: &SharedState) -> Duration {
    state.tuning.network.snapshot_max_hold()
}

fn snapshot_age_within(cut: i64, now_ns: i64, limit: Duration) -> crate::Result<()> {
    let age_ns = u64::try_from(now_ns.saturating_sub(cut)).unwrap_or(0);
    let age = Duration::from_nanos(age_ns);
    if age <= limit {
        return Ok(());
    }
    Err(crate::Error::TxnSnapshotTooOld {
        age_ms: u64::try_from(age.as_millis()).unwrap_or(u64::MAX),
        limit_ms: u64::try_from(limit.as_millis()).unwrap_or(u64::MAX),
    })
}

#[cfg(test)]
#[path = "snapshot_age_tests.rs"]
mod tests;
