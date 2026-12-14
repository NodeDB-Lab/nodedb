// SPDX-License-Identifier: Apache-2.0

//! A SELECT with no FROM clause: `SELECT 1`, `SELECT count(*)`,
//! `SELECT 1 WHERE EXISTS (SELECT 1 FROM t)`.
//!
//! A SELECT list with no aggregate and no scalar subquery folds at plan time
//! into its one row. Any other FROM-less SELECT reads one constant row of no
//! column, as PostgreSQL does. Its WHERE, scalar subqueries, aggregates,
//! GROUP BY and HAVING plan over that row as they plan over a join's merged
//! rows.
//!
//! A WHERE with no subquery folds at plan time when the constant folder
//! reduces it. A true WHERE keeps the row, and a false or NULL one filters
//! it out. Any other WHERE filters the row at run time.

use sqlparser::ast::{self, Select};

use super::helpers::convert_projection;
use super::select_stmt::{PlannedSelect, has_aggregation, joined_rows_naming};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::join::joined_tail::{JoinedSelect, finish_joined_select};
use crate::planner::lateral::predicate_walk::holds_subquery;
use crate::planner::subquery::holds_select_list_scalar;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::temporal::TemporalScope;
use crate::types::*;

/// The inputs of one FROM-less SELECT.
pub(super) struct ConstantSelect<'a> {
    pub select: &'a Select,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: TemporalScope,
    /// The query's ORDER BY. DISTINCT ON ranks the rows by it.
    pub order_by: Option<&'a ast::OrderBy>,
}

/// Plan a FROM-less SELECT. A maintenance function (`ARRAY_FLUSH` /
/// `ARRAY_COMPACT`) plans as itself.
pub(super) fn plan_constant_select(
    query: ConstantSelect<'_>,
    scope: TableScope,
) -> Result<PlannedSelect> {
    let ConstantSelect {
        select,
        catalog,
        functions,
        temporal,
        order_by,
    } = query;
    if let Some(plan) =
        crate::planner::array_fn::try_plan_array_maint_fn(&select.projection, catalog)?
    {
        return Ok(PlannedSelect { plan, scope });
    }
    refuse_wildcard(&select.projection)?;
    let verdict = fold_where(select, catalog, functions, &scope)?;
    if verdict.selection.is_none()
        && !has_aggregation(select, functions)
        && !holds_select_list_scalar(&select.projection)
    {
        let plan = fold_select_list(select, catalog, functions, &scope, verdict.volatile)?;
        return Ok(PlannedSelect { plan, scope });
    }
    let mut body = select.clone();
    body.selection = verdict.selection;
    let one_row = SqlPlan::ConstantResult {
        columns: Vec::new(),
        values: Vec::new(),
        cast_types: Vec::new(),
        volatile: verdict.volatile,
    };
    let plan = finish_joined_select(JoinedSelect {
        select: &body,
        plan: one_row,
        scope: &scope,
        catalog,
        functions,
        temporal,
        order_by,
    })?;
    let naming = joined_rows_naming(&plan);
    Ok(PlannedSelect {
        plan,
        scope: scope.with_column_naming(naming),
    })
}

/// A `*` has no table to expand over. Every FROM-less shape refuses it, with
/// or without an aggregate, a subquery or a WHERE.
pub(in crate::planner::select) fn refuse_wildcard(items: &[ast::SelectItem]) -> Result<()> {
    if items.iter().any(|item| {
        matches!(
            item,
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)
        )
    }) {
        return Err(no_table_wildcard());
    }
    Ok(())
}

fn no_table_wildcard() -> SqlError {
    SqlError::Parse {
        detail: "SELECT * with no tables specified is not valid".into(),
    }
}

/// What a FROM-less WHERE leaves of the constant row.
struct WhereVerdict {
    /// The WHERE the row plans under. `None` keeps the row. A folded false
    /// or NULL WHERE is the literal `false`.
    selection: Option<ast::Expr>,
    /// Whether the folded WHERE called a volatile function. Its plan is then
    /// never cached, so the next execution evaluates the call again.
    volatile: bool,
}

/// Fold the WHERE of a FROM-less SELECT. A WHERE that holds a subquery stays
/// as written: a subquery join plans it over the constant row. So does one
/// the folder cannot reduce.
fn fold_where(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<WhereVerdict> {
    let Some(selection) = &select.selection else {
        return Ok(WhereVerdict {
            selection: None,
            volatile: false,
        });
    };
    if holds_subquery(selection) {
        return Ok(WhereVerdict {
            selection: Some(selection.clone()),
            volatile: false,
        });
    }
    let mut predicate =
        crate::resolver::expr::convert_expr(selection, &ColumnScope::Relations(scope))?;
    let volatile = crate::types::plan::expr_is_volatile(&predicate);
    let crs = catalog.crs_context();
    let session = catalog.session_context();
    if crate::planner::session_substitute::resolve_session_expr(&mut predicate, &session, &crs) {
        catalog.mark_session_dependent();
    }
    let folded = crate::planner::const_fold::fold_constant_scoped(
        &predicate,
        functions,
        crate::planner::const_fold::FoldScope::Once,
        &crs,
    )?;
    let keeps_row = match folded {
        // A predicate the folder cannot reduce filters the row at run time.
        None => {
            return Ok(WhereVerdict {
                selection: Some(selection.clone()),
                volatile: false,
            });
        }
        Some(SqlValue::Bool(keeps)) => keeps,
        Some(SqlValue::Null) => false,
        Some(other) => return Err(super::where_type::non_boolean_where(&predicate, &other)),
    };
    Ok(WhereVerdict {
        selection: (!keeps_row).then(|| ast::Expr::Value(ast::Value::Boolean(false).into())),
        volatile,
    })
}

/// The one row a FROM-less SELECT list folds to. `volatile` marks a WHERE
/// that called a volatile function. A star has no table to expand, so it is
/// refused.
fn fold_select_list(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    scope: &TableScope,
    mut volatile: bool,
) -> Result<SqlPlan> {
    let projection = convert_projection(&select.projection, scope)?;
    let mut columns = Vec::new();
    let mut values = Vec::new();
    let mut cast_types = Vec::new();
    for proj in &projection {
        cast_types.push(match proj {
            Projection::Computed {
                expr: SqlExpr::Cast { to_type, .. },
                ..
            } => Some(to_type.clone()),
            // A predicate is boolean, so `SELECT 1 = NULL` is a NULL boolean.
            Projection::Computed { expr, .. }
                if crate::planner::predicate_fold::is_predicate_expr(expr) =>
            {
                Some("BOOLEAN".into())
            }
            // An integer expression folds to an `i64`. Its PostgreSQL
            // width types the column: `SELECT 1` is `integer`, and
            // `SELECT 1::INT8 * 2` is `bigint`.
            Projection::Computed { expr, .. } => {
                crate::resolver::expr::int_width_of(expr, &ColumnScope::Relations(scope))
                    .map(|width| width.type_name().to_ascii_uppercase())
            }
            _ => None,
        });
        match proj {
            Projection::Computed { expr, alias } => {
                columns.push(alias.clone());
                volatile |= crate::types::plan::expr_is_volatile(expr);
                values.push(crate::planner::catalog_expr_fold::eval_catalog_constant(
                    expr, catalog, functions,
                )?);
            }
            Projection::Column(name) => {
                columns.push(name.clone());
                values.push(SqlValue::Null);
            }
            Projection::Star | Projection::QualifiedStar(_) => {
                return Err(no_table_wildcard());
            }
            Projection::CpComputed { alias, .. } => {
                columns.push(alias.clone());
                values.push(SqlValue::Null);
            }
        }
    }
    Ok(SqlPlan::ConstantResult {
        columns,
        values,
        cast_types,
        volatile,
    })
}

#[cfg(test)]
mod tests;
