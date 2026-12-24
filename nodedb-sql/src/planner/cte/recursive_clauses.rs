// SPDX-License-Identifier: Apache-2.0

//! The clauses an arm of a `WITH RECURSIVE` definition can carry.
//!
//! The recursion reads an arm's SELECT list, FROM and WHERE. Every other
//! clause is refused: the recursion does not run it, and dropping it returns
//! rows the statement does not ask for.

use std::ops::ControlFlow;

use sqlparser::ast::{self, Visit, Visitor};

use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;

/// An arm of a recursive definition, as an error names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Arm {
    Anchor,
    Recursive,
}

impl Arm {
    fn describe(self) -> &'static str {
        match self {
            Arm::Anchor => "the anchor arm",
            Arm::Recursive => "the recursive arm",
        }
    }
}

/// The refusal of `shape` in `arm`. `next` names the supported form.
pub(super) fn refuse(arm: Arm, shape: &str, next: &str) -> SqlError {
    SqlError::FeatureNotSupported {
        detail: format!(
            "{shape} in {} of WITH RECURSIVE is not supported. {next}",
            arm.describe()
        ),
    }
}

/// Refuse each clause of `select` that the recursion does not run.
pub(super) fn refuse_unread_clauses(
    select: &ast::Select,
    arm: Arm,
    functions: &FunctionRegistry,
) -> Result<()> {
    const MOVE: &str = "Move it to the query that reads the definition";
    if matches!(
        select.distinct,
        Some(ast::Distinct::Distinct | ast::Distinct::On(_))
    ) {
        return Err(refuse(
            arm,
            "DISTINCT",
            "Write UNION instead of UNION ALL to drop duplicate rows",
        ));
    }
    let grouped = match &select.group_by {
        ast::GroupByExpr::All(_) => true,
        ast::GroupByExpr::Expressions(keys, modifiers) => !keys.is_empty() || !modifiers.is_empty(),
    };
    let clause = if grouped {
        "GROUP BY"
    } else if select.having.is_some() {
        "HAVING"
    } else if select.qualify.is_some() {
        "QUALIFY"
    } else if select.top.is_some() {
        "TOP"
    } else if select.into.is_some() {
        "INTO"
    } else {
        ""
    };
    if !clause.is_empty() {
        return Err(refuse(arm, clause, MOVE));
    }
    for expr in select_expressions(select) {
        if contains_aggregate(expr, functions) {
            return Err(refuse(arm, &format!("the aggregate in '{expr}'"), MOVE));
        }
        if contains_window(expr) {
            return Err(refuse(
                arm,
                &format!("the window function in '{expr}'"),
                MOVE,
            ));
        }
    }
    Ok(())
}

/// Refuse a subquery in the SELECT list, WHERE or join condition of
/// `select`. The recursion evaluates each expression over one row.
pub(super) fn refuse_subqueries(select: &ast::Select, arm: Arm) -> Result<()> {
    for expr in select_expressions(select) {
        if any_subquery(expr, &mut |_| true) {
            return Err(refuse(
                arm,
                &format!("the subquery in '{expr}'"),
                "Filter on it in the query that reads the definition",
            ));
        }
    }
    Ok(())
}

/// Every expression of `select`'s SELECT list, WHERE and join conditions.
pub(super) fn select_expressions(select: &ast::Select) -> Vec<&ast::Expr> {
    let items = select.projection.iter().filter_map(|item| match item {
        ast::SelectItem::UnnamedExpr(expr)
        | ast::SelectItem::ExprWithAlias { expr, .. }
        | ast::SelectItem::ExprWithAliases { expr, .. } => Some(expr),
        ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => None,
    });
    let conditions = select
        .from
        .iter()
        .flat_map(|from| &from.joins)
        .filter_map(|join| match join_constraint(&join.join_operator) {
            Some(ast::JoinConstraint::On(expr)) => Some(expr),
            _ => None,
        });
    items
        .chain(select.selection.as_ref())
        .chain(conditions)
        .collect()
}

/// The constraint `operator` carries, when it has one.
pub(super) fn join_constraint(operator: &ast::JoinOperator) -> Option<&ast::JoinConstraint> {
    use ast::JoinOperator::*;
    match operator {
        Join(c) | Inner(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | FullOuter(c)
        | CrossJoin(c) | Semi(c) | LeftSemi(c) | RightSemi(c) | Anti(c) | LeftAnti(c)
        | RightAnti(c) | StraightJoin(c) => Some(c),
        AsOf { constraint, .. } => Some(constraint),
        CrossApply | OuterApply | ArrayJoin | LeftArrayJoin | InnerArrayJoin => None,
    }
}

/// Whether a subquery at any depth of `expr` satisfies `test`.
pub(super) fn any_subquery(expr: &ast::Expr, test: &mut dyn FnMut(&ast::Query) -> bool) -> bool {
    struct Finder<'a> {
        test: &'a mut dyn FnMut(&ast::Query) -> bool,
    }
    impl Visitor for Finder<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
            if (self.test)(query) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    expr.visit(&mut Finder { test }).is_break()
}

/// Whether `expr` calls a function with an OVER clause.
fn contains_window(expr: &ast::Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();

        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<Self::Break> {
            match expr {
                ast::Expr::Function(call) if call.over.is_some() => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    expr.visit(&mut Finder).is_break()
}
