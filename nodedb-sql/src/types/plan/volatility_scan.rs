// SPDX-License-Identifier: Apache-2.0

//! Volatility scanning over plan expressions.
//!
//! A plan holding a volatile call must re-plan per execution, so the plan
//! cache never replays a frozen value.

use crate::planner::const_fold::default_registry;
use crate::types::filter::{Filter, FilterExpr};
use crate::types::query::{AggregateExpr, Projection, SortKey, WindowSpec};
use crate::types::{MergePlanAction, MergePlanClause, RecursiveScanPlan};
use crate::types_expr::SqlExpr;

/// Whether any filter predicate contains a volatile function call.
pub(super) fn filters_volatile(filters: &[Filter]) -> bool {
    filters.iter().any(|f| match &f.expr {
        FilterExpr::Expr(e) => expr_is_volatile(e),
        FilterExpr::And(items) | FilterExpr::Or(items) => filters_volatile(items),
        FilterExpr::Not(inner) => filters_volatile(std::slice::from_ref(inner)),
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. } => false,
    })
}

/// Whether any projection entry runs a Control-Plane expression or volatile call.
pub(super) fn projection_volatile(projection: &[Projection]) -> bool {
    super::expr_scan::projection_is_cp_computed(projection)
        || projection.iter().any(|p| match p {
            Projection::Computed { expr, .. } | Projection::CpComputed { expr, .. } => {
                expr_is_volatile(expr)
            }
            Projection::Column(_) | Projection::Star | Projection::QualifiedStar(_) => false,
        })
}

/// Whether either arm of a recursive scan holds a volatile call.
pub(super) fn recursion_volatile(plan: &RecursiveScanPlan) -> bool {
    [
        &plan.base_filters,
        &plan.recursive_filters,
        &plan.step.filters,
    ]
    .into_iter()
    .any(|filters| filters_volatile(filters))
        || projection_volatile(&plan.projection)
        || projection_volatile(&plan.step.projection)
}

pub(super) fn sort_keys_volatile(keys: &[SortKey]) -> bool {
    keys.iter().any(|k| expr_is_volatile(&k.expr))
}

pub(super) fn aggregates_volatile(aggs: &[AggregateExpr]) -> bool {
    aggs.iter().any(|agg| agg.args.iter().any(expr_is_volatile))
}

pub(super) fn windows_volatile(windows: &[WindowSpec]) -> bool {
    windows.iter().any(|w| {
        w.args.iter().any(expr_is_volatile)
            || w.partition_by.iter().any(expr_is_volatile)
            || sort_keys_volatile(&w.order_by)
    })
}

pub(super) fn assignments_volatile(assigns: &[(String, SqlExpr)]) -> bool {
    assigns.iter().any(|(_, expr)| expr_is_volatile(expr))
}

pub(super) fn merge_clauses_volatile(clauses: &[MergePlanClause]) -> bool {
    clauses.iter().any(|clause| {
        filters_volatile(&clause.extra_predicate)
            || match &clause.action {
                MergePlanAction::Update { assignments } => assignments_volatile(assignments),
                MergePlanAction::Insert { values, .. } => values.iter().any(expr_is_volatile),
                MergePlanAction::Delete | MergePlanAction::DoNothing => false,
            }
    })
}

/// Whether an expression tree contains a call to a `Volatile` function.
pub fn expr_is_volatile(expr: &SqlExpr) -> bool {
    expr_calls(expr, &|name| default_registry().is_volatile(name))
}

/// Whether an expression tree contains a call to a function whose name
/// `matches` accepts.
pub fn expr_calls(expr: &SqlExpr, matches: &dyn Fn(&str) -> bool) -> bool {
    let calls = |e: &SqlExpr| expr_calls(e, matches);
    match expr {
        SqlExpr::Function { name, args, .. } => matches(name) || args.iter().any(calls),
        SqlExpr::BinaryOp { left, right, .. } => calls(left) || calls(right),
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => calls(expr),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_some_and(calls)
                || when_then
                    .iter()
                    .any(|(when, then)| calls(when) || calls(then))
                || else_expr.as_deref().is_some_and(calls)
        }
        SqlExpr::InList { expr, list, .. } => calls(expr) || list.iter().any(calls),
        SqlExpr::QuantifiedCompare { left, right, .. } => calls(left) || calls(right),
        SqlExpr::Between {
            expr, low, high, ..
        } => calls(expr) || calls(low) || calls(high),
        SqlExpr::Like { expr, pattern, .. } => calls(expr) || calls(pattern),
        SqlExpr::ArrayLiteral(items) => items.iter().any(calls),
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {
            false
        }
    }
}
