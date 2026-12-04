// SPDX-License-Identifier: BUSL-1.1

//! `QueryOp` classification.

use nodedb_physical::physical_plan::QueryOp;

use super::describe::{describe_plan, returning_command_verb};
use super::kind::PlanKind;

pub(super) fn describe_query(op: &QueryOp) -> PlanKind {
    match op {
        // Exchange / UnbudgetedScan mean the plan wasn't yet resolved/unwrapped — recurse.
        QueryOp::Exchange(exchange) => describe_plan(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => describe_plan(inner),

        // PostProcess reshapes a multi-row subquery; its kind is the child's.
        QueryOp::PostProcess { input, .. } => describe_plan(input),

        // Constant/catalog-scan expressions compile to ProviderScan, and a
        // SetOp resolves to a ProviderScan of merged rows: each element
        // streams as its own pgwire row.
        QueryOp::ProviderScan { .. }
        | QueryOp::SetOp { .. }
        | QueryOp::Aggregate { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::HashJoin { .. }
        | QueryOp::NestedLoopJoin { .. }
        | QueryOp::SortMergeJoin { .. }
        | QueryOp::RecursiveScan { .. }
        | QueryOp::RecursiveValue { .. }
        | QueryOp::LateralTopK { .. }
        | QueryOp::LateralLoop { .. } => PlanKind::MultiRow,

        // Intra-plan stages: their payload feeds the next stage of the same
        // plan and never reaches a client.
        QueryOp::PartialAggregate { .. }
        | QueryOp::PartialAggregateState { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. } => PlanKind::Execution,
    }
}

pub(super) fn returning_verb_query(op: &QueryOp) -> Option<&'static str> {
    match op {
        QueryOp::Exchange(exchange) => returning_command_verb(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => returning_command_verb(inner),
        QueryOp::PostProcess { input, .. } => returning_command_verb(input),
        QueryOp::ProviderScan { .. }
        | QueryOp::SetOp { .. }
        | QueryOp::Aggregate { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::HashJoin { .. }
        | QueryOp::NestedLoopJoin { .. }
        | QueryOp::SortMergeJoin { .. }
        | QueryOp::RecursiveScan { .. }
        | QueryOp::RecursiveValue { .. }
        | QueryOp::LateralTopK { .. }
        | QueryOp::LateralLoop { .. }
        | QueryOp::PartialAggregate { .. }
        | QueryOp::PartialAggregateState { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. } => None,
    }
}
