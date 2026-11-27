// SPDX-License-Identifier: Apache-2.0

//! A SELECT with no FROM clause: `SELECT 1`, `SELECT 'hello'`.
//!
//! Its one row folds at plan time. A scalar subquery in its SELECT list
//! joins as a scalar cross join above a one-row constant relation, and the
//! SELECT list reads the value the join attaches.

use sqlparser::ast::Select;

use super::helpers::convert_projection;
use super::select_stmt::{PlannedSelect, has_aggregation};
use super::subquery_wrap::wrap_subquery_joins_filtered;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::subquery::{SelectListQuery, SelectListScalars, extract_select_list_scalars};
use crate::resolver::columns::TableScope;
use crate::temporal::TemporalScope;
use crate::types::*;

/// Plan a FROM-less SELECT as its constant row. A maintenance function
/// (`ARRAY_FLUSH` / `ARRAY_COMPACT`) plans as itself.
pub(super) fn plan_constant_select(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
    scope: TableScope,
) -> Result<PlannedSelect> {
    // Intercept maintenance functions (ARRAY_FLUSH / ARRAY_COMPACT)
    // before falling through to constant evaluation.
    if let Some(plan) =
        crate::planner::array_fn::try_plan_array_maint_fn(&select.projection, catalog)?
    {
        return Ok(PlannedSelect { plan, scope });
    }
    if let Some(scalars) = extract_select_list_scalars(SelectListQuery {
        items: &select.projection,
        outer: &scope,
        first_index: 0,
        catalog,
        functions,
        temporal,
    })? {
        let plan = constant_row_scalars(select, scalars, functions, &scope)?;
        return Ok(PlannedSelect { plan, scope });
    }
    let projection = convert_projection(&select.projection, &scope)?;
    let mut columns = Vec::new();
    let mut values = Vec::new();
    let mut cast_types = Vec::new();
    let mut volatile = false;
    for (i, proj) in projection.iter().enumerate() {
        cast_types.push(match proj {
            Projection::Computed {
                expr: SqlExpr::Cast { to_type, .. },
                ..
            } => Some(to_type.clone()),
            // An integer expression folds to an `i64`. Its PostgreSQL
            // width types the column: `SELECT 1` is `integer`, and
            // `SELECT 1::INT8 * 2` is `bigint`.
            Projection::Computed { expr, .. } => crate::resolver::expr::int_width_of(
                expr,
                &crate::resolver::ColumnScope::Relations(&scope),
            )
            .map(|width| width.type_name().to_ascii_uppercase()),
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
            _ => {
                columns.push(format!("col{i}"));
                values.push(SqlValue::Null);
            }
        }
    }
    Ok(PlannedSelect {
        plan: SqlPlan::ConstantResult {
            columns,
            values,
            cast_types,
            volatile,
        },
        scope,
    })
}

/// The one row of a FROM-less SELECT whose items hold scalar subqueries.
///
/// A constant relation of one row and no column is the outer side. Each
/// scalar cross join attaches its value to that row: NULL for an empty
/// subquery, SQLSTATE `21000` for one of two or more rows. The outermost
/// join projects the SELECT list.
fn constant_row_scalars(
    select: &Select,
    scalars: SelectListScalars,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<SqlPlan> {
    if has_aggregation(select, functions) {
        return Err(SqlError::FeatureNotSupported {
            detail: "an aggregate beside a scalar subquery in a SELECT with no FROM clause is \
                     not supported; select the aggregate from a relation"
                .into(),
        });
    }
    let item_scope = scalars.item_scope(scope)?;
    let projection = convert_projection(&scalars.items, &item_scope)?;
    let one_row = SqlPlan::ConstantResult {
        columns: Vec::new(),
        values: Vec::new(),
        cast_types: Vec::new(),
        volatile: false,
    };
    let mut plan = wrap_subquery_joins_filtered(one_row, scalars.joins, Vec::new());
    if let SqlPlan::Join {
        projection: join_projection,
        ..
    } = &mut plan
    {
        *join_projection = projection;
    }
    Ok(plan)
}
