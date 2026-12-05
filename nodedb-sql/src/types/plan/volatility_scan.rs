// SPDX-License-Identifier: Apache-2.0

//! Volatility scanning over plan expressions.
//!
//! A plan holding a volatile call must re-plan per execution, so the plan
//! cache never replays a frozen value.

use crate::planner::const_fold::default_registry;
use crate::types_expr::SqlExpr;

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
