// SPDX-License-Identifier: Apache-2.0

//! The join side a correlated scalar or IN subquery plans to.
//!
//! The inner query keeps its local predicates and projects each correlation
//! column under a working key. The outer query then joins it on those keys,
//! so one plan of the inner query serves every outer row.

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast::{self, Visit, Visitor};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::ast_helpers::rebuild_and_expr;

use super::correlate::{CorrelatedBody, SubqueryForm};

/// The working key the `index`th correlation column carries in the rows of
/// a correlated side. It holds no dot, so the join qualifies it with the
/// side.
pub(crate) fn corr_key(index: usize) -> String {
    format!("{WORKING_FIELD_MARK}corr_{index}")
}

/// The SELECT item `expr AS "<key>"`.
pub(super) fn keyed_item(expr: ast::Expr, key: &str) -> ast::SelectItem {
    ast::SelectItem::ExprWithAlias {
        expr,
        alias: ast::Ident::with_quote('"', key),
    }
}

/// The reference `"<qualifier>"."<key>"` to a field of a correlated side.
pub(super) fn side_field(qualifier: &str, key: &str) -> ast::Expr {
    ast::Expr::CompoundIdentifier(vec![
        ast::Ident::with_quote('"', qualifier),
        ast::Ident::with_quote('"', key),
    ])
}

/// The one expression a scalar or IN subquery selects, with its alias.
/// `None` for a star, several items, or no item.
pub(super) fn single_item(select: &ast::Select) -> Option<(ast::Expr, Option<ast::Ident>)> {
    let [item] = select.projection.as_slice() else {
        return None;
    };
    match item {
        ast::SelectItem::UnnamedExpr(expr) => Some((expr.clone(), None)),
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((expr.clone(), Some(alias.clone()))),
        ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::QualifiedWildcard(..)
        | ast::SelectItem::Wildcard(_) => None,
    }
}

/// The inner SELECT of a correlated side: `select` with its WHERE narrowed
/// to the local conjuncts and its SELECT list set to `value_items` followed
/// by one item per correlation column.
pub(super) fn side_select(
    select: &ast::Select,
    body: &CorrelatedBody,
    value_items: Vec<ast::SelectItem>,
) -> ast::Select {
    let mut inner = select.clone();
    inner.selection = if body.local_conjuncts.is_empty() {
        None
    } else {
        Some(rebuild_and_expr(body.local_conjuncts.clone()))
    };
    inner.projection = value_items;
    inner.projection.extend(
        body.inner_columns
            .iter()
            .enumerate()
            .map(|(index, column)| keyed_item(column.clone(), &corr_key(index))),
    );
    inner
}

/// Add every correlation column to the GROUP BY of `select`, so each group
/// belongs to one correlation key. `GROUP BY ALL` is refused.
pub(super) fn group_by_correlation(
    select: &mut ast::Select,
    body: &CorrelatedBody,
    form: SubqueryForm,
) -> Result<()> {
    match &mut select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) => {
            exprs.extend(body.inner_columns.iter().cloned());
            Ok(())
        }
        ast::GroupByExpr::All(_) => Err(SqlError::FeatureNotSupported {
            detail: format!(
                "GROUP BY ALL {} that reads the outer query is not supported; \
                 list the grouping expressions",
                form.place()
            ),
        }),
    }
}

/// The join keys of a correlated side: each outer column paired with the
/// working key its inner column carries.
pub(super) fn side_keys(body: &CorrelatedBody) -> Vec<(String, String)> {
    body.on
        .iter()
        .enumerate()
        .map(|(index, (outer, _))| (outer.clone(), corr_key(index)))
        .collect()
}

/// Whether `select` groups its rows: a GROUP BY clause with any key.
pub(super) fn is_grouped(select: &ast::Select) -> bool {
    match &select.group_by {
        ast::GroupByExpr::All(_) => true,
        ast::GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
    }
}

/// Whether `select` is an aggregate with no GROUP BY: an aggregate call in
/// its SELECT list, or a HAVING clause. It yields exactly one row before
/// HAVING.
pub(super) fn is_ungrouped_aggregate(select: &ast::Select, functions: &FunctionRegistry) -> bool {
    if is_grouped(select) {
        return false;
    }
    select.having.is_some()
        || select.projection.iter().any(|item| match item {
            ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. }
            | ast::SelectItem::ExprWithAliases { expr, .. } => {
                crate::aggregate_walk::contains_aggregate(expr, functions)
            }
            ast::SelectItem::QualifiedWildcard(..) | ast::SelectItem::Wildcard(_) => false,
        })
}

/// Refuse the shapes a correlated side cannot keep per outer row: a window
/// function in the SELECT list ranks across every correlation key, and
/// `DISTINCT ON` keeps one row across them.
pub(super) fn refuse_cross_key_shapes(select: &ast::Select, form: SubqueryForm) -> Result<()> {
    if matches!(select.distinct, Some(ast::Distinct::On(_))) {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "DISTINCT ON {} that reads the outer query is not supported",
                form.place()
            ),
        });
    }
    let mut windows = WindowFinder::default();
    let _ = select.projection.visit(&mut windows);
    if windows.found {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "a window function {} that reads the outer query is not supported",
                form.place()
            ),
        });
    }
    Ok(())
}

/// Finds a window call (a call with OVER) outside nested subqueries.
#[derive(Default)]
struct WindowFinder {
    found: bool,
    query_depth: u32,
}

impl Visitor for WindowFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &ast::Query) -> std::ops::ControlFlow<()> {
        self.query_depth += 1;
        std::ops::ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> std::ops::ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        std::ops::ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> std::ops::ControlFlow<()> {
        if self.query_depth == 0
            && let ast::Expr::Function(f) = expr
            && f.over.is_some()
        {
            self.found = true;
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    }
}

/// The row bound of `query`: its LIMIT, or `None` for no LIMIT, and its
/// OFFSET. `LIMIT ALL` and `LIMIT NULL` bound nothing.
pub(super) fn query_bounds(query: &ast::Query) -> Result<(Option<usize>, usize)> {
    let (limit, offset) = match &query.limit_clause {
        Some(ast::LimitClause::LimitOffset { limit, offset, .. }) => {
            (limit.as_ref(), offset.as_ref().map(|o| &o.value))
        }
        Some(ast::LimitClause::OffsetCommaLimit { offset, limit }) => (Some(limit), Some(offset)),
        None => (None, None),
    };
    let limit = match limit {
        Some(expr) => crate::coerce::checked_row_bound("LIMIT", expr)?.limit(),
        None => None,
    };
    let offset = match offset {
        Some(expr) => crate::coerce::checked_row_bound("OFFSET", expr)?.offset(),
        None => 0,
    };
    Ok((limit, offset))
}

/// `subquery` with `select` as its body and neither ORDER BY nor any row
/// bound. The caller sets the ORDER BY a shape needs.
pub(super) fn side_query(subquery: &ast::Query, select: ast::Select) -> ast::Query {
    let mut query = subquery.clone();
    *query.body = ast::SetExpr::Select(Box::new(select));
    query.order_by = None;
    query.limit_clause = None;
    query.fetch = None;
    query
}

/// Refuse `FETCH`, which a correlated side cannot bound per outer row.
pub(super) fn refuse_fetch(query: &ast::Query, form: SubqueryForm) -> Result<()> {
    if query.fetch.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "FETCH {} that reads the outer query is not supported",
                form.place()
            ),
        });
    }
    Ok(())
}
