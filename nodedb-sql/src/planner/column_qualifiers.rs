// SPDX-License-Identifier: Apache-2.0

//! Dropping the qualifier of the columns that name given relations.
//!
//! The rows of one relation carry its columns unqualified. An expression
//! over such rows names each of that relation's columns bare. A column of
//! any other relation keeps its qualifier.

use crate::types::SqlExpr;

/// `expr` with each column qualified by one of `names` unqualified. Every
/// other column keeps its qualifier.
pub(crate) fn unqualify_columns(expr: &mut SqlExpr, names: &[&str]) {
    requalify(expr, &|table: Option<&str>| {
        table
            .filter(|table| !names.contains(table))
            .map(str::to_string)
    });
}

/// Rewrite each column of `expr` to the qualifier `qualifier` gives it.
fn requalify(expr: &mut SqlExpr, qualifier: &impl Fn(Option<&str>) -> Option<String>) {
    match expr {
        SqlExpr::Column { table, .. } => *table = qualifier(table.as_deref()),
        SqlExpr::Literal(_) | SqlExpr::Wildcard | SqlExpr::Subquery(_) => {}
        SqlExpr::BinaryOp { left, right, .. } => {
            requalify(left, qualifier);
            requalify(right, qualifier);
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => requalify(expr, qualifier),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter_mut().for_each(|arg| requalify(arg, qualifier));
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(operand) = operand {
                requalify(operand, qualifier);
            }
            for (when, then) in when_then.iter_mut() {
                requalify(when, qualifier);
                requalify(then, qualifier);
            }
            if let Some(else_expr) = else_expr {
                requalify(else_expr, qualifier);
            }
        }
        SqlExpr::InList { expr, list, .. } => {
            requalify(expr, qualifier);
            list.iter_mut().for_each(|item| requalify(item, qualifier));
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            requalify(expr, qualifier);
            requalify(low, qualifier);
            requalify(high, qualifier);
        }
        SqlExpr::Like { expr, pattern, .. } => {
            requalify(expr, qualifier);
            requalify(pattern, qualifier);
        }
    }
}
