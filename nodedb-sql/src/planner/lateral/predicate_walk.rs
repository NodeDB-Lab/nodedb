// SPDX-License-Identifier: Apache-2.0

//! Walks over the predicates of a LATERAL SELECT body: conjunct splitting,
//! relation reads and subquery detection.

use core::ops::ControlFlow;

use sqlparser::ast::{self, Visit, Visitor};

use crate::types::*;

/// Whether `expr` holds a subquery at any depth.
pub(crate) fn holds_subquery(expr: &ast::Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
            match expr {
                ast::Expr::Subquery(_)
                | ast::Expr::Exists { .. }
                | ast::Expr::InSubquery { .. } => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    expr.visit(&mut Finder).is_break()
}

/// The AND-ed conjuncts of `expr`, in order.
pub(super) fn conjuncts<'a>(expr: &'a ast::Expr, out: &mut Vec<&'a ast::Expr>) {
    match expr {
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        ast::Expr::Nested(inner) => conjuncts(inner, out),
        other => out.push(other),
    }
}

/// Whether `filter` reads a field of `relation`. A field with no qualifier
/// names no single relation, so it counts as a read.
pub(super) fn filter_reads_relation(filter: &Filter, relation: &str) -> bool {
    let reads = |field: &str| {
        field
            .rsplit_once('.')
            .is_none_or(|(qualifier, _)| qualifier == relation)
    };
    match &filter.expr {
        FilterExpr::Comparison { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Between { field, .. }
        | FilterExpr::IsNull { field }
        | FilterExpr::IsNotNull { field } => reads(field),
        FilterExpr::And(filters) | FilterExpr::Or(filters) => filters
            .iter()
            .any(|filter| filter_reads_relation(filter, relation)),
        FilterExpr::Not(filter) => filter_reads_relation(filter, relation),
        FilterExpr::Expr(expr) => crate::types::plan::referenced_columns(expr)
            .iter()
            .any(|column| reads(column)),
    }
}

/// Whether `filter` holds a subquery.
pub(super) fn filter_holds_subquery(filter: &Filter) -> bool {
    match &filter.expr {
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. } => false,
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            filters.iter().any(filter_holds_subquery)
        }
        FilterExpr::Not(filter) => filter_holds_subquery(filter),
        FilterExpr::Expr(expr) => expr_holds_subquery(expr),
    }
}

/// Whether `expr` holds a subquery at any depth.
fn expr_holds_subquery(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Subquery(_) => true,
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Wildcard => false,
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            expr_holds_subquery(left) || expr_holds_subquery(right)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => expr_holds_subquery(expr),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter().any(expr_holds_subquery)
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_holds_subquery)
                || when_then
                    .iter()
                    .any(|(when, then)| expr_holds_subquery(when) || expr_holds_subquery(then))
                || else_expr.as_deref().is_some_and(expr_holds_subquery)
        }
        SqlExpr::InList { expr, list, .. } => {
            expr_holds_subquery(expr) || list.iter().any(expr_holds_subquery)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => expr_holds_subquery(expr) || expr_holds_subquery(low) || expr_holds_subquery(high),
        SqlExpr::Like { expr, pattern, .. } => {
            expr_holds_subquery(expr) || expr_holds_subquery(pattern)
        }
    }
}
