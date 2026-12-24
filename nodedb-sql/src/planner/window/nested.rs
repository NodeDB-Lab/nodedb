// SPDX-License-Identifier: Apache-2.0

//! Window calls inside a SELECT-list expression.
//!
//! The executor evaluates every window function first and writes its value
//! into the row under the spec's name. Computed entries, ORDER BY and the
//! projection run after that, over the same row. So a window call inside an
//! expression plans as its own spec under a working key, and the expression
//! reads that key. The response star leaves a working key out, so no client
//! sees one.
//!
//! The spec side and the projection side both lift the same SELECT list, and
//! one item gives the same keys each time.

use std::ops::ControlFlow;

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast::{self, Visit, VisitMut, Visitor, VisitorMut};

use crate::error::{Result, SqlError};
use crate::planner::select::convert_projection;
use crate::planner::select::helpers::unaliased_item_name;
use crate::resolver::columns::TableScope;
use crate::types::Projection;

/// The working key of window call `call` in SELECT-list item `item`.
///
/// Output names compare in lower case, so the key holds no upper-case letter.
fn window_value_key(item: usize, call: usize) -> String {
    format!("{WORKING_FIELD_MARK}window_{item}_{call}")
}

/// Whether the row key `key` holds the value of a lifted window call.
pub fn is_window_value_key(key: &str) -> bool {
    key.strip_prefix(WORKING_FIELD_MARK)
        .is_some_and(|name| name.starts_with("window_"))
}

/// Whether `node` holds a window call of its own. A window inside a subquery
/// belongs to that subquery.
pub(crate) fn holds_window_call<N: Visit>(node: &N) -> bool {
    node.visit(&mut WindowFinder { query_depth: 0 }).is_break()
}

/// Breaks on a function call with an OVER clause outside every subquery.
struct WindowFinder {
    query_depth: usize,
}

impl Visitor for WindowFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        match expr {
            ast::Expr::Function(func) if self.query_depth == 0 && func.over.is_some() => {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

/// The window call `expr` is, with or without parentheses around it.
pub(super) fn whole_window_call(expr: &ast::Expr) -> Option<&ast::Function> {
    match expr {
        ast::Expr::Nested(inner) => whole_window_call(inner),
        ast::Expr::Function(func) if func.over.is_some() => Some(func),
        _ => None,
    }
}

/// An expression whose window calls are replaced by their working keys.
pub(super) struct LiftedExpr {
    /// The expression, reading each window value under its key.
    expr: ast::Expr,
    /// Each window call with its key, in the order the expression holds them.
    pub(super) calls: Vec<(String, ast::Function)>,
}

/// The window calls inside `expr`, the SELECT-list item at `item`. `None`
/// when the item is itself a window call or holds none.
pub(super) fn lift_window_calls(item: usize, expr: &ast::Expr) -> Option<LiftedExpr> {
    if whole_window_call(expr).is_some() || !holds_window_call(expr) {
        return None;
    }
    let mut lifter = WindowLifter {
        item,
        query_depth: 0,
        calls: Vec::new(),
    };
    let mut expr = expr.clone();
    let _ = VisitMut::visit(&mut expr, &mut lifter);
    Some(LiftedExpr {
        expr,
        calls: lifter.calls,
    })
}

/// Replaces each window call outside a subquery by a reference to its key.
struct WindowLifter {
    item: usize,
    query_depth: usize,
    calls: Vec<(String, ast::Function)>,
}

impl VisitorMut for WindowLifter {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<()> {
        if self.query_depth == 0
            && let ast::Expr::Function(func) = expr
            && func.over.is_some()
        {
            let key = window_value_key(self.item, self.calls.len());
            let reference = ast::Expr::Identifier(ast::Ident::with_quote('"', key.clone()));
            self.calls.push((key, func.clone()));
            *expr = reference;
        }
        ControlFlow::Continue(())
    }
}

/// The projection of a SELECT list whose rows carry the window values.
///
/// Only a caller that also plans the specs of `extract_window_functions` for
/// the same list calls this. Any other SELECT list has no window values to
/// read, so it converts through `convert_projection`.
pub(crate) fn convert_windowed_projection(
    items: &[ast::SelectItem],
    scope: &TableScope,
) -> Result<Vec<Projection>> {
    let mut keys = Vec::new();
    let mut rewritten = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let (expr, alias) = match item {
            ast::SelectItem::UnnamedExpr(expr) => (expr, None),
            ast::SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            ast::SelectItem::ExprWithAliases { .. }
            | ast::SelectItem::QualifiedWildcard(..)
            | ast::SelectItem::Wildcard(_) => {
                rewritten.push(item.clone());
                continue;
            }
        };
        let Some(lifted) = lift_window_calls(index, expr) else {
            rewritten.push(item.clone());
            continue;
        };
        keys.extend(lifted.calls.into_iter().map(|(key, _)| key));
        rewritten.push(ast::SelectItem::ExprWithAlias {
            expr: lifted.expr,
            // The item keeps the name its written text gives it.
            alias: alias
                .cloned()
                .unwrap_or_else(|| ast::Ident::with_quote('"', unaliased_item_name(expr))),
        });
    }
    if keys.is_empty() {
        return convert_projection(items, scope);
    }
    convert_projection(&rewritten, &scope.with_output_names(keys))
}

/// Refuse a window call inside the arguments, PARTITION BY or ORDER BY of
/// the window call `func`.
pub(super) fn refuse_window_in_window(func: &ast::Function) -> Result<()> {
    if !holds_window_call(func) {
        return Ok(());
    }
    Err(SqlError::WindowingError {
        detail: format!(
            "window function calls cannot be nested: '{func}'; compute the inner window in a \
             derived table and apply the outer one outside"
        ),
    })
}

#[cfg(test)]
#[path = "nested_tests.rs"]
mod tests;
