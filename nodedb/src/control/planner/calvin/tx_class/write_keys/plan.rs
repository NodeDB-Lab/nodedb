// SPDX-License-Identifier: BUSL-1.1

//! The write keys of one physical plan, by engine family.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use super::set::WriteKeys;
use super::{columnar, crdt, document, graph, kv, restore, vector};
use crate::control::planner::calvin::write_class::is_write_plan;

/// The write keys of every write task among `tasks`. A task that writes
/// nothing adds none.
pub fn task_write_keys(tasks: &[PhysicalTask]) -> crate::Result<WriteKeys> {
    let mut keys = WriteKeys::default();
    for task in tasks.iter().filter(|task| is_write_plan(&task.plan)) {
        add_plan_write_keys(&mut keys, &task.plan)?;
    }
    Ok(keys)
}

/// Add the Calvin write keys of `plan` to `keys`.
///
/// Every write op of every engine is matched by name. A write with row
/// identity locks its rows, and the scheduler adds an `Intent` lock on their
/// collection. A write without one locks its whole collection. A graph write
/// locks its edges and nodes on their key homes.
///
/// A write no single transaction can sequence, and a plan that writes
/// nothing, is refused with a typed error. The caller never builds a
/// transaction that the scheduler will refuse at dispatch.
pub fn add_plan_write_keys(keys: &mut WriteKeys, plan: &PhysicalPlan) -> crate::Result<()> {
    match plan {
        PhysicalPlan::Document(op) => document::add_keys(keys, op),
        PhysicalPlan::Kv(op) => kv::add_keys(keys, op),
        PhysicalPlan::Vector(op) => vector::add_keys(keys, op),
        PhysicalPlan::Graph(op) => graph::add_keys(keys, op),
        PhysicalPlan::Crdt(op) => crdt::add_keys(keys, op),
        PhysicalPlan::Columnar(op) => columnar::add_columnar_keys(keys, op),
        PhysicalPlan::Timeseries(op) => columnar::add_timeseries_keys(keys, op),
        PhysicalPlan::Array(op) => columnar::add_array_keys(keys, op),
        PhysicalPlan::Meta(MetaOp::RestoreRedo(batch)) => restore::add_keys(keys, batch),
        PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => Err(not_a_write(
            "a text, spatial, query, meta or cluster-fanned plan",
        )),
    }
}

/// A plan in a Calvin write set that writes nothing. `what` names it.
pub(super) fn not_a_write(what: &str) -> crate::Error {
    crate::Error::Internal {
        detail: format!(
            "internal invariant break: {what} writes nothing, yet it reached the Calvin \
             write-key extraction; the builders skip every plan `is_write_plan` refuses"
        ),
    }
}

/// A write that no Calvin transaction sequences, with the reason.
pub(super) fn unsequenced(reason: &str) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!("this write cannot run as a Calvin transaction: {reason}"),
    }
}

/// Two transactions, the lower one sequenced first, each taking the lock
/// keys the scheduler expands from the `TxClass` the builders produce. A
/// guard is sound only when the higher transaction waits for the lower one.
#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
