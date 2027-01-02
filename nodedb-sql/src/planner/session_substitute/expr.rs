// SPDX-License-Identifier: Apache-2.0

//! Recursive expression-tree substitution for session scalar functions.

use nodedb_crs::CrsContext;
use nodedb_query::functions::SessionEvalContext;

use super::plan::resolve_session_in_plan_mut;
use crate::planner::fold_value::ndb_to_sql_value;
use crate::types::{
    AggregateExpr, Filter, FilterExpr, Projection, SortKey, SqlExpr, SqlValue, WindowSpec,
};

/// Whether `name` names a zero-argument SQL scalar function whose value comes
/// from the caller's session state rather than a row or clock.
pub fn is_session_function(name: &str) -> bool {
    name.eq_ignore_ascii_case("current_user")
        || name.eq_ignore_ascii_case("session_user")
        || name.eq_ignore_ascii_case("current_role")
        || name.eq_ignore_ascii_case("user")
        || name.eq_ignore_ascii_case("current_catalog")
        || name.eq_ignore_ascii_case("current_database")
        || name.eq_ignore_ascii_case("pg_client_encoding")
        || name.eq_ignore_ascii_case("pg_backend_pid")
}

/// Evaluate a session function name against `session`, returning `None` when
/// `name` is not a session-dependent function.
pub(super) fn eval_session_function(
    name: &str,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> Option<nodedb_types::Value> {
    if !is_session_function(name) {
        return None;
    }
    let lowered = name.to_ascii_lowercase();
    nodedb_query::functions::eval_function_with_session(&lowered, &[], crs, session).ok()
}

/// Substitute every zero-arg session function inside `expr` in place using
/// `session`. Returns `true` when at least one replacement occurred.
pub fn resolve_session_expr(
    expr: &mut SqlExpr,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    match expr {
        SqlExpr::Function { name, args, .. } => {
            let mut changed = false;
            for arg in args.iter_mut() {
                changed |= resolve_session_expr(arg, session, crs);
            }
            if args.is_empty()
                && let Some(value) = eval_session_function(name, session, crs)
            {
                *expr = SqlExpr::Literal(ndb_to_sql_value(value));
                return true;
            }
            if name.eq_ignore_ascii_case("jwt_claim") && args.len() == 1 {
                match &args[0] {
                    SqlExpr::Literal(SqlValue::String(path)) => {
                        let value = session.resolve_jwt_claim(path);
                        *expr = SqlExpr::Literal(ndb_to_sql_value(value));
                        return true;
                    }
                    SqlExpr::Literal(SqlValue::Null) => {
                        *expr = SqlExpr::Literal(SqlValue::Null);
                        return true;
                    }
                    _ => return true,
                }
            }
            changed
        }
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            resolve_session_expr(left, session, crs) | resolve_session_expr(right, session, crs)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => resolve_session_expr(expr, session, crs),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            let mut changed = operand
                .as_deref_mut()
                .is_some_and(|e| resolve_session_expr(e, session, crs));
            for (when, then) in when_then.iter_mut() {
                changed |= resolve_session_expr(when, session, crs);
                changed |= resolve_session_expr(then, session, crs);
            }
            if let Some(else_e) = else_expr.as_deref_mut() {
                changed |= resolve_session_expr(else_e, session, crs);
            }
            changed
        }
        SqlExpr::InList { expr, list, .. } => {
            let mut changed = resolve_session_expr(expr, session, crs);
            for item in list.iter_mut() {
                changed |= resolve_session_expr(item, session, crs);
            }
            changed
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            resolve_session_expr(expr, session, crs)
                | resolve_session_expr(low, session, crs)
                | resolve_session_expr(high, session, crs)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            resolve_session_expr(expr, session, crs) | resolve_session_expr(pattern, session, crs)
        }
        SqlExpr::ArrayLiteral(items) => {
            let mut changed = false;
            for item in items.iter_mut() {
                changed |= resolve_session_expr(item, session, crs);
            }
            changed
        }
        SqlExpr::Subquery(plan) => resolve_session_in_plan_mut(plan, session, crs),
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Wildcard => false,
    }
}

pub(super) fn resolve_filter(
    filter: &mut Filter,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    match &mut filter.expr {
        FilterExpr::Expr(expr) => resolve_session_expr(expr, session, crs),
        FilterExpr::And(items) | FilterExpr::Or(items) => resolve_filters(items, session, crs),
        FilterExpr::Not(inner) => resolve_filter(inner, session, crs),
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. } => false,
    }
}

pub(super) fn resolve_filters(
    filters: &mut [Filter],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for filter in filters.iter_mut() {
        changed |= resolve_filter(filter, session, crs);
    }
    changed
}

pub(crate) fn resolve_projections(
    projection: &mut [Projection],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for item in projection.iter_mut() {
        if let Projection::Computed { expr, .. } | Projection::CpComputed { expr, .. } = item {
            changed |= resolve_session_expr(expr, session, crs);
        }
    }
    changed
}

pub(super) fn resolve_sort_keys(
    keys: &mut [SortKey],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for key in keys.iter_mut() {
        changed |= resolve_session_expr(&mut key.expr, session, crs);
    }
    changed
}

pub(super) fn resolve_aggregates(
    aggregates: &mut [AggregateExpr],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for agg in aggregates.iter_mut() {
        for arg in agg.args.iter_mut() {
            changed |= resolve_session_expr(arg, session, crs);
        }
    }
    changed
}

pub(super) fn resolve_windows(
    windows: &mut [WindowSpec],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for win in windows.iter_mut() {
        for arg in win.args.iter_mut() {
            changed |= resolve_session_expr(arg, session, crs);
        }
        for part in win.partition_by.iter_mut() {
            changed |= resolve_session_expr(part, session, crs);
        }
        changed |= resolve_sort_keys(&mut win.order_by, session, crs);
    }
    changed
}

pub(super) fn resolve_assignments(
    assigns: &mut [(String, SqlExpr)],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for (_, expr) in assigns.iter_mut() {
        changed |= resolve_session_expr(expr, session, crs);
    }
    changed
}
