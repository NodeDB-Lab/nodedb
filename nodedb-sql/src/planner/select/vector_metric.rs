// SPDX-License-Identifier: Apache-2.0

//! Vector distance metric resolution and scalar distance call rewriting.

use crate::resolver::columns::TableScope;
use crate::types::{DistanceMetric, SqlExpr, SqlValue};

/// Rewrite scalar `vector_distance(col, query)` calls in `expr` to
/// `vector_metric_distance(col, query, '<metric>')` when `col` resolves to a
/// table whose configured vector index uses a metric other than `L2`.
pub(crate) fn rewrite_scalar_vector_distance_in_expr(expr: &mut SqlExpr, scope: &TableScope) {
    match expr {
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => {
            for arg in args.iter_mut() {
                rewrite_scalar_vector_distance_in_expr(arg, scope);
            }
            if !*distinct
                && name.eq_ignore_ascii_case("vector_distance")
                && args.len() == 2
                && let SqlExpr::Column { table, name: col } = &args[0]
                && let Some(resolved) = scope.resolve_table_for_column(table.as_deref(), col)
                && let Some(metric) = resolved.info.vector_index_metric(col)
                && metric != DistanceMetric::L2
            {
                *name = "vector_metric_distance".to_string();
                args.push(SqlExpr::Literal(SqlValue::String(
                    metric.as_str().to_string(),
                )));
            }
        }
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            rewrite_scalar_vector_distance_in_expr(left, scope);
            rewrite_scalar_vector_distance_in_expr(right, scope);
        }
        SqlExpr::UnaryOp { expr: inner, .. }
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => {
            rewrite_scalar_vector_distance_in_expr(inner, scope);
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(op) = operand {
                rewrite_scalar_vector_distance_in_expr(op, scope);
            }
            for (w, t) in when_then {
                rewrite_scalar_vector_distance_in_expr(w, scope);
                rewrite_scalar_vector_distance_in_expr(t, scope);
            }
            if let Some(el) = else_expr {
                rewrite_scalar_vector_distance_in_expr(el, scope);
            }
        }
        SqlExpr::InList {
            expr: target, list, ..
        } => {
            rewrite_scalar_vector_distance_in_expr(target, scope);
            for item in list {
                rewrite_scalar_vector_distance_in_expr(item, scope);
            }
        }
        SqlExpr::Between {
            expr: target,
            low,
            high,
            ..
        } => {
            rewrite_scalar_vector_distance_in_expr(target, scope);
            rewrite_scalar_vector_distance_in_expr(low, scope);
            rewrite_scalar_vector_distance_in_expr(high, scope);
        }
        SqlExpr::Like {
            expr: target,
            pattern,
            ..
        } => {
            rewrite_scalar_vector_distance_in_expr(target, scope);
            rewrite_scalar_vector_distance_in_expr(pattern, scope);
        }
        SqlExpr::ArrayLiteral(elems) => {
            for e in elems {
                rewrite_scalar_vector_distance_in_expr(e, scope);
            }
        }
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {
        }
    }
}
