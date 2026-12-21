// SPDX-License-Identifier: BUSL-1.1

//! The footprint of a task, from its plan and the core's registries.
//!
//! A read of named state gets `Keys`, and a write of named state gets
//! `Write`. An op whose plan names only an index, an aggregate or a
//! transaction asks the core's registries for the rest. An op this module
//! cannot bound to keys is a task of its whole database. A misfiled write
//! breaks the fence, so every match is exhaustive. A write names the
//! vShard its events carry, the task's own: its events advance that
//! vShard's partition. A task of a transaction also keys its overlay.

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};

use crate::data::executor::task::ExecutionTask;

use super::array::{array_footprint, cluster_array_footprint};
use super::class::{Footprint, Scope};
use super::crdt::crdt_footprint;
use super::document::document_footprint;
use super::engines::{
    columnar_footprint, spatial_footprint, text_footprint, timeseries_footprint, vector_footprint,
};
use super::graph::graph_footprint;
use super::keys::read_of;
use super::kv::kv_footprint;
use super::meta::{cluster_event_footprint, meta_footprint};
use super::registry::FenceRegistry;

/// The footprint of `task` on the core `registry` reads.
pub(in crate::data::executor) fn footprint(
    task: &ExecutionTask,
    registry: &dyn FenceRegistry,
) -> Footprint {
    let scope = Scope::of(task, registry);
    plan_footprint(task.plan(), &scope).in_txn(scope.txn)
}

/// The footprint of `plan`, run in `scope`.
pub(in crate::data::executor) fn plan_footprint(
    plan: &PhysicalPlan,
    scope: &Scope<'_>,
) -> Footprint {
    match plan {
        PhysicalPlan::Document(op) => document_footprint(op, scope),
        PhysicalPlan::Kv(op) => kv_footprint(op, scope),
        PhysicalPlan::Vector(op) => vector_footprint(op, scope),
        PhysicalPlan::Text(op) => text_footprint(op, scope),
        PhysicalPlan::Columnar(op) => columnar_footprint(op, scope),
        PhysicalPlan::Timeseries(op) => timeseries_footprint(op, scope),
        PhysicalPlan::Spatial(op) => spatial_footprint(op, scope),
        PhysicalPlan::Query(op) => query_footprint(op, scope),
        PhysicalPlan::Graph(op) => graph_footprint(op, scope),
        PhysicalPlan::Crdt(op) => crdt_footprint(op, scope),
        PhysicalPlan::Array(op) => array_footprint(op, scope),
        PhysicalPlan::ClusterArray(op) => cluster_array_footprint(op, scope),
        PhysicalPlan::Meta(op) => meta_footprint(op, scope),
        PhysicalPlan::ClusterEvent(op) => cluster_event_footprint(op, scope),
    }
}

fn query_footprint(op: &QueryOp, scope: &Scope<'_>) -> Footprint {
    match op {
        QueryOp::Aggregate {
            collection, input, ..
        } => match input {
            Some(input) => read_of(collection, scope).join(plan_footprint(input, scope)),
            None => read_of(collection, scope),
        },
        QueryOp::PartialAggregate { collection, .. } | QueryOp::FacetCounts { collection, .. } => {
            read_of(collection, scope)
        }
        // Post-processing / UnbudgetedScan run over their input alone.
        QueryOp::PostProcess { input, .. } | QueryOp::UnbudgetedScan(input) => {
            plan_footprint(input, scope)
        }
        QueryOp::Exchange(_)
        | QueryOp::ProviderScan { .. }
        | QueryOp::SetOp { .. }
        | QueryOp::PartialAggregateState { .. }
        | QueryOp::HashJoin { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. }
        | QueryOp::NestedLoopJoin { .. }
        | QueryOp::SortMergeJoin { .. }
        | QueryOp::RecursiveScan { .. }
        | QueryOp::RecursiveValue { .. }
        | QueryOp::LateralTopK { .. }
        | QueryOp::LateralLoop { .. } => scope.whole_database(),
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
