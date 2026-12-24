// SPDX-License-Identifier: BUSL-1.1

//! The child plans a query op reads its rows from.

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};

/// The child plans `op` reads its rows from.
pub(super) fn children(op: &QueryOp) -> Vec<&PhysicalPlan> {
    match op {
        QueryOp::Exchange(exchange) => vec![&*exchange.child],
        QueryOp::UnbudgetedScan(inner) => vec![&**inner],
        QueryOp::PostProcess { input, .. } => vec![&**input],
        QueryOp::SetOp { inputs, .. } => inputs.iter().collect(),
        QueryOp::Aggregate { input, .. }
        | QueryOp::PartialAggregateState { input, .. }
        | QueryOp::RecursiveScan { input, .. } => input.iter().map(|child| &**child).collect(),
        QueryOp::HashJoin {
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        } => [left_input, right_input, left_bitmap, right_bitmap]
            .into_iter()
            .flatten()
            .map(|child| &**child)
            .collect(),
        QueryOp::NestedLoopJoin {
            left_input,
            right_input,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_input,
            right_input,
            ..
        } => [left_input, right_input]
            .into_iter()
            .flatten()
            .map(|child| &**child)
            .collect(),
        QueryOp::LateralTopK {
            outer_plan,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            on_subqueries,
            ..
        } => std::iter::once(&**outer_plan)
            .chain(on_subqueries.iter().map(|on| &*on.plan))
            .collect(),
        QueryOp::ProviderScan { .. }
        | QueryOp::PartialAggregate { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::RecursiveValue { .. } => Vec::new(),
    }
}

/// The child plans `op` reads its rows from, mutable.
pub(super) fn children_mut(op: &mut QueryOp) -> Vec<&mut PhysicalPlan> {
    match op {
        QueryOp::Exchange(exchange) => vec![&mut *exchange.child],
        QueryOp::UnbudgetedScan(inner) => vec![&mut **inner],
        QueryOp::PostProcess { input, .. } => vec![&mut **input],
        QueryOp::SetOp { inputs, .. } => inputs.iter_mut().collect(),
        QueryOp::Aggregate { input, .. }
        | QueryOp::PartialAggregateState { input, .. }
        | QueryOp::RecursiveScan { input, .. } => {
            input.iter_mut().map(|child| &mut **child).collect()
        }
        QueryOp::HashJoin {
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        } => [left_input, right_input, left_bitmap, right_bitmap]
            .into_iter()
            .flatten()
            .map(|child| &mut **child)
            .collect(),
        QueryOp::NestedLoopJoin {
            left_input,
            right_input,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_input,
            right_input,
            ..
        } => [left_input, right_input]
            .into_iter()
            .flatten()
            .map(|child| &mut **child)
            .collect(),
        QueryOp::LateralTopK {
            outer_plan,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            on_subqueries,
            ..
        } => std::iter::once(&mut **outer_plan)
            .chain(on_subqueries.iter_mut().map(|on| &mut *on.plan))
            .collect(),
        QueryOp::ProviderScan { .. }
        | QueryOp::PartialAggregate { .. }
        | QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::RecursiveValue { .. } => Vec::new(),
    }
}
