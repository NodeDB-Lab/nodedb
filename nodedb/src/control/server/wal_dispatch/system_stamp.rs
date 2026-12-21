// SPDX-License-Identifier: BUSL-1.1

//! Fix the system-time ordinal a write stamps before its WAL record exists.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::{CalvinInstall, ColumnarOp, MetaOp};
use nodedb_types::OrdinalClock;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::shared::write_admission::plan_writes_user_data;
use crate::control::wal_replication::columnar_rows;

/// Fix the system-time ordinal `plan`'s write stamps, and return it. The
/// funnel writes it into every WAL record of the write and hands it to the
/// Data Plane apply, so the live apply and every replay of the records stamp
/// the same versions.
///
/// - A columnar insert fixes the run of ordinals its rows stamp, and writes
///   the run's first ordinal into the plan (`ColumnarOp::Insert::system_from`).
///   An UPDATE fixes the one ordinal its new versions stamp
///   (`ColumnarOp::Update::system_from`,
///   `ColumnarOp::ResolvedUpdate::system_from`). A DELETE fixes the one
///   ordinal the tombstones that close its keys stamp
///   (`ColumnarOp::Delete::system_from`,
///   `ColumnarOp::ResolvedDelete::system_from`), and so does a TRUNCATE
///   (`ColumnarOp::Truncate::system_from`). The returned ordinal is the
///   run's first, or the one ordinal.
/// - The install of a Calvin slice stamps the transaction's ordinal, which
///   every replica derives from the epoch instant and position.
/// - Every other write of user data (KV, timeseries, array, document, and
///   the rest) stamps one ordinal for the write.
/// - A plan that writes no user data returns `None`.
///
/// `carried` is the ordinal the leader of the applied replicated entry
/// reserved, which every replica stamps. It folds into `clock`. Without one,
/// the funnel reserves from `clock`.
///
/// The funnel calls it under the write-admission guard, right before it
/// appends the write's WAL record, so a later write to the same key reserves
/// a later ordinal. A plan that already carries a columnar run keeps it.
///
/// The match over [`PhysicalPlan`] is exhaustive (`wildcard_enum_match_arm`
/// is denied), so a future plan variant decides by name how the funnel fixes
/// its ordinal.
pub fn stamp_system_ordinals(
    plan: &mut PhysicalPlan,
    clock: &OrdinalClock,
    carried: Option<i64>,
) -> Option<i64> {
    match plan {
        PhysicalPlan::Columnar(op) => return stamp_columnar_op(op, clock, carried),
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            calvin: Some(install),
            ..
        }) => return Some(calvin_install_ordinal(install, clock)),
        PhysicalPlan::Document(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => {}
    }
    if !plan_writes_user_data(plan) {
        return None;
    }
    Some(one_ordinal(clock, carried))
}

/// The one ordinal a write stamps: `carried`, folded into `clock`, else a
/// fresh ordinal of `clock`.
fn one_ordinal(clock: &OrdinalClock, carried: Option<i64>) -> i64 {
    match carried {
        Some(ordinal) => {
            clock.update_from_remote(ordinal);
            ordinal
        }
        None => clock.next_ordinal(),
    }
}

/// The ordinal of the Calvin slice `install` installs, folded into `clock`.
fn calvin_install_ordinal(install: &CalvinInstall, clock: &OrdinalClock) -> i64 {
    let ordinal = nodedb_types::calvin_txn_ordinal(install.epoch_system_ms, install.position);
    clock.update_from_remote(ordinal);
    ordinal
}

fn stamp_columnar_op(
    op: &mut ColumnarOp,
    clock: &OrdinalClock,
    carried: Option<i64>,
) -> Option<i64> {
    match op {
        ColumnarOp::Insert {
            payload,
            surrogates,
            system_from: system_from @ None,
            ..
        } => {
            let rows = columnar_rows(payload, surrogates.len());
            let first = match carried {
                Some(first) => {
                    let last = i64::try_from(rows.saturating_sub(1)).unwrap_or(i64::MAX);
                    clock.update_from_remote(first.saturating_add(last));
                    first
                }
                None => clock.reserve(rows),
            };
            *system_from = Some(first);
            Some(first)
        }
        // An update's new versions, and the tombstones of a delete or a
        // truncate, stamp one ordinal for the statement.
        ColumnarOp::Update {
            system_from: system_from @ None,
            ..
        }
        | ColumnarOp::ResolvedUpdate {
            system_from: system_from @ None,
            ..
        }
        | ColumnarOp::Delete {
            system_from: system_from @ None,
            ..
        }
        | ColumnarOp::ResolvedDelete {
            system_from: system_from @ None,
            ..
        }
        | ColumnarOp::Truncate {
            system_from: system_from @ None,
            ..
        } => {
            let ordinal = one_ordinal(clock, carried);
            *system_from = Some(ordinal);
            Some(ordinal)
        }
        // A plan that carries its ordinal keeps it.
        ColumnarOp::Insert { system_from, .. }
        | ColumnarOp::Update { system_from, .. }
        | ColumnarOp::ResolvedUpdate { system_from, .. }
        | ColumnarOp::Delete { system_from, .. }
        | ColumnarOp::ResolvedDelete { system_from, .. }
        | ColumnarOp::Truncate { system_from, .. } => *system_from,
        ColumnarOp::Scan { .. }
        | ColumnarOp::ResolveDml { .. }
        | ColumnarOp::MaterializeScan { .. } => None,
    }
}

#[cfg(test)]
#[path = "system_stamp_tests.rs"]
mod tests;
