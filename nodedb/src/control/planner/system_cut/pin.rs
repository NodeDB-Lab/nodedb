// SPDX-License-Identifier: BUSL-1.1

//! Pin every `AS OF SYSTEM TIME` of one statement under one read cut.
//!
//! The planner lowers `AS OF SYSTEM TIME <ms>` to `SystemTimeScope::AsOf`.
//! Before the statement's tasks leave the Control Plane, this pass takes the
//! statement's read cut once (`read_cut::statement_cap`), sized by the
//! latest cut of the statement, and rewrites every `AsOf` to
//! `SystemTimeScope::Pinned`: the last ordinal of its millisecond, capped at
//! the cut. Every Data Plane read of the statement then reads one cut, on
//! every core and every node. A future time reads the state at the
//! statement and never a later write.
//!
//! A statement inside a transaction block reads the block's snapshot instead
//! ([`pin_txn_snapshot`]): every read that names no system time reads at
//! `SystemTimeScope::TxnSnapshot`, and an explicit `AS OF SYSTEM TIME` pins
//! under the snapshot, never past it.

use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::{DatabaseId, SystemTimeScope};

use crate::control::read_cut::{StatementCap, mirror_cap, statement_cap};
use crate::control::state::SharedState;

use super::sites::{for_each_cut_site, for_each_cut_site_ref};

/// What pinning a statement's cuts did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CutPinning {
    /// True when the read cut capped at least one cut. A capped cut depends
    /// on when the statement ran, so its plan never enters a plan cache. An
    /// uncapped cut reads the same rows whenever it runs.
    pub capped: bool,
}

/// Pin every unpinned `AS OF SYSTEM TIME` cut in `tasks` under one read cut
/// of `state`. A task set with no unpinned cut takes no read cut. The read
/// cut is cheaper when every cut is in the past (`statement_cap`).
pub async fn pin_statement_cuts(
    state: &SharedState,
    tasks: &mut [PhysicalTask],
) -> crate::Result<CutPinning> {
    let latest = tasks
        .iter()
        .filter_map(|task| latest_unpinned_ms(&task.plan))
        .max();
    let Some(latest_as_of_ms) = latest else {
        return Ok(CutPinning::default());
    };
    // A task on a read-only mirror pins under the mirror's cap. Any other task
    // shares one local read cut, taken only if one needs it.
    let mut local = None;
    let mut pinning = CutPinning::default();
    for task in tasks.iter_mut() {
        let cap = match mirror_cap(state, task.database_id)? {
            Some(cap) => cap,
            None => match local {
                Some(cap) => cap,
                None => {
                    let cap = statement_cap(state, latest_as_of_ms).await?;
                    local = Some(cap);
                    cap
                }
            },
        };
        for_each_cut_site(&mut task.plan, &mut |site| {
            pinning.capped |= pin_site(site, cap);
        });
    }
    Ok(pinning)
}

/// Pin every unpinned `AS OF SYSTEM TIME` cut in a single direct `plan` under
/// one read cut of `state`. Takes no read cut when `plan` holds no unpinned cut.
pub async fn pin_single_plan_cuts(
    state: &SharedState,
    database_id: DatabaseId,
    plan: &mut nodedb_physical::physical_plan::PhysicalPlan,
) -> crate::Result<CutPinning> {
    let Some(latest_as_of_ms) = latest_unpinned_ms(plan) else {
        return Ok(CutPinning::default());
    };
    let cap = match mirror_cap(state, database_id)? {
        Some(cap) => cap,
        None => statement_cap(state, latest_as_of_ms).await?,
    };
    let mut pinning = CutPinning::default();
    for_each_cut_site(plan, &mut |site| {
        pinning.capped |= pin_site(site, cap);
    });
    Ok(pinning)
}

/// Whether `tasks` hold an `AS OF SYSTEM TIME` cut no statement pinned yet.
pub fn holds_unpinned_cut(tasks: &[PhysicalTask]) -> bool {
    tasks
        .iter()
        .any(|task| latest_unpinned_ms(&task.plan).is_some())
}

/// Whether a single direct `plan` holds an `AS OF SYSTEM TIME` cut not pinned yet.
pub fn plan_holds_unpinned_cut(plan: &nodedb_physical::physical_plan::PhysicalPlan) -> bool {
    latest_unpinned_ms(plan).is_some()
}

/// The latest millisecond of a cut in `plan` no statement pinned yet, or
/// `None` when `plan` holds no such cut.
fn latest_unpinned_ms(plan: &nodedb_physical::physical_plan::PhysicalPlan) -> Option<i64> {
    let mut latest: Option<i64> = None;
    for_each_cut_site_ref(plan, &mut |scope| {
        let ms = match *scope {
            SystemTimeScope::AsOf(ms) => Some(ms),
            SystemTimeScope::Current
            | SystemTimeScope::Pinned { .. }
            | SystemTimeScope::TxnSnapshot { .. }
            | SystemTimeScope::AllVersions => None,
        };
        latest = latest.max(ms);
    });
    latest
}

/// Pin one cut under `cap`. Returns true when the cap lowered it.
fn pin_site(scope: &mut SystemTimeScope, cap: StatementCap) -> bool {
    match *scope {
        SystemTimeScope::AsOf(ms) => {
            let (pinned, capped) = pin_ms(ms, cap);
            *scope = pinned;
            capped
        }
        SystemTimeScope::Current
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. }
        | SystemTimeScope::AllVersions => false,
    }
}

/// Pin every read of `tasks` to a transaction block's snapshot, `snapshot`
/// as a cap: its ordinal and the cut marker that fixes it.
///
/// A read that names no system time reads at `TxnSnapshot`, which merges
/// the block's own staged writes. An `AS OF SYSTEM TIME` reads at its own
/// cut, capped at the snapshot, and merges none. An all-versions read keeps
/// its scope.
pub fn pin_txn_snapshot(tasks: &mut [PhysicalTask], snapshot: StatementCap) {
    for task in tasks.iter_mut() {
        pin_plan_txn_snapshot(&mut task.plan, snapshot);
    }
}

/// [`pin_txn_snapshot`] for one plan built outside the SQL planner.
pub fn pin_plan_txn_snapshot(
    plan: &mut nodedb_physical::physical_plan::PhysicalPlan,
    snapshot: StatementCap,
) {
    for_each_cut_site(plan, &mut |site| pin_snapshot_site(site, snapshot));
    pin_graph_snapshot(plan, snapshot);
}

/// Pin every graph read of `plan` and its child plans to the snapshot. A
/// live walk reads the snapshot with the transaction's staged edge writes
/// merged on top. A walk at a cut past the snapshot reads at the snapshot.
fn pin_graph_snapshot(
    plan: &mut nodedb_physical::physical_plan::PhysicalPlan,
    snapshot: StatementCap,
) {
    if let nodedb_physical::physical_plan::PhysicalPlan::Graph(op) = plan
        && let Some(scope) = op.read_scope_mut()
    {
        pin_graph_scope(scope, snapshot);
    }
    for child in crate::control::planner::plan_children::children_mut(plan) {
        pin_graph_snapshot(child, snapshot);
    }
}

/// Pin one graph read scope to the snapshot `snapshot`.
fn pin_graph_scope(scope: &mut GraphReadScope, snapshot: StatementCap) {
    match scope.system {
        GraphSystemCut::Live => {
            scope.system = GraphSystemCut::TxnSnapshot(snapshot.cap);
            scope.cut_marker = snapshot.marker;
        }
        GraphSystemCut::AtOrdinal(ordinal) if ordinal > snapshot.cap => {
            scope.system = GraphSystemCut::AtOrdinal(snapshot.cap);
            scope.cut_marker = snapshot.marker;
        }
        GraphSystemCut::AtOrdinal(_)
        | GraphSystemCut::TxnSnapshot(_)
        | GraphSystemCut::AllVersions => {}
    }
}

/// Pin one read to the snapshot `snapshot`.
fn pin_snapshot_site(scope: &mut SystemTimeScope, snapshot: StatementCap) {
    match *scope {
        SystemTimeScope::Current => {
            *scope = SystemTimeScope::TxnSnapshot {
                ordinal: snapshot.cap,
                cut_marker: snapshot.marker,
            };
        }
        SystemTimeScope::AsOf(ms) => {
            *scope = pin_ms(ms, snapshot).0;
        }
        SystemTimeScope::Pinned { ordinal, .. } if ordinal > snapshot.cap => {
            *scope = SystemTimeScope::Pinned {
                ordinal: snapshot.cap,
                cut_marker: snapshot.marker,
            };
        }
        SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. }
        | SystemTimeScope::AllVersions => {}
    }
}

/// The pinned scope of a cut at `ms` under `cap`, and whether the cap
/// lowered it.
fn pin_ms(ms: i64, cap: StatementCap) -> (SystemTimeScope, bool) {
    let cut = cap.pin(ms);
    let pinned = SystemTimeScope::Pinned {
        ordinal: cut.ordinal,
        cut_marker: cut.marker,
    };
    let capped = cut.ordinal < nodedb_types::ms_to_ordinal_upper(ms).max(0);
    (pinned, capped)
}

#[cfg(test)]
#[path = "pin_tests.rs"]
mod tests;
