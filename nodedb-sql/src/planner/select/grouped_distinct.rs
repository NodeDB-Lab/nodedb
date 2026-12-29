// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT` and `DISTINCT ON` over a GROUP BY result.
//!
//! A grouped plan emits one row per group. DISTINCT and DISTINCT ON read
//! those rows after HAVING and before LIMIT. A tail over the grouped plan
//! restates the SELECT list over the group rows and removes the duplicates.
//! `DISTINCT ON` keeps the first group row of each key in ORDER BY order.

use sqlparser::ast;

use super::order_by::group_row_exprs;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::aggregate_cp_wrap::{group_row_expr, group_row_projection};
use crate::planner::join::distinct_on::{FirstRowPerGroup, SelectDistinct, first_row_per_group};
use crate::resolver::columns::TableScope;
use crate::types::{CtePlan, SortKey, SqlPlan};

/// `plan`, a grouped plan with its ORDER BY attached, with `distinct`
/// applied to its group rows. `items` is the raw SELECT list.
///
/// The returned tail projects the SELECT list itself. A grouped shape this
/// cannot restate is refused rather than returned with its duplicates.
pub(super) fn distinct_over_groups(
    plan: SqlPlan,
    distinct: SelectDistinct<'_>,
    items: &[ast::SelectItem],
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<SqlPlan> {
    // A derived FROM plans to a CTE whose outer query holds the groups.
    if let SqlPlan::Cte(CtePlan { definitions, outer }) = plan {
        return Ok(SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(distinct_over_groups(
                *outer, distinct, items, functions, scope,
            )?),
        }));
    }
    match distinct {
        SelectDistinct::None => Ok(plan),
        SelectDistinct::All => {
            let projection = group_row_projection(&plan, items, functions, scope)?;
            Ok(SqlPlan::Subquery {
                input: Box::new(plan),
                filters: Vec::new(),
                projection,
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                offset: 0,
                distinct: true,
                limit: None,
            })
        }
        SelectDistinct::On(on) => distinct_on_groups(plan, on, items, functions, scope),
    }
}

/// The first group row of each `on` key, in the order of the sort keys
/// ORDER BY attached to the aggregate. The kept rows sort by the same keys.
fn distinct_on_groups(
    plan: SqlPlan,
    on: &[ast::Expr],
    items: &[ast::SelectItem],
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<SqlPlan> {
    let variant = plan.variant_name();
    let SqlPlan::Aggregate {
        input,
        group_by,
        group_by_aliases,
        output_order,
        mut aggregates,
        having,
        limit,
        grouping_sets,
        sort_keys,
    } = plan
    else {
        return Err(SqlError::Unsupported {
            detail: format!(
                "DISTINCT ON over a grouped query planned as {variant}; \
                 group the rows in a derived table and apply DISTINCT ON outside it"
            ),
        });
    };
    // A key can name an aggregate the SELECT list does not compute. It
    // joins the aggregate list, so every group row carries it.
    let mut partition_by =
        group_row_exprs(on, &mut aggregates, &group_by, items, functions, scope)?;
    // A group row keys its fields by bare name. A key qualified by the one
    // relation names the same field.
    if let Some(table) = scope.single_table() {
        let names = crate::planner::ast_helpers::single_table_qualifiers(table);
        for expr in &mut partition_by {
            crate::planner::column_qualifiers::unqualify_columns(expr, &names);
        }
    }
    let grouped = SqlPlan::Aggregate {
        input,
        group_by,
        group_by_aliases,
        output_order,
        aggregates,
        having,
        limit,
        grouping_sets,
        sort_keys: Vec::new(),
    };
    let projection = group_row_projection(&grouped, items, functions, scope)?;
    // The rows ranked here carry their final names: a key its SELECT alias.
    let partition_by = partition_by
        .into_iter()
        .map(|expr| group_row_expr(&grouped, expr))
        .collect::<Result<Vec<_>>>()?;
    let sort_keys = sort_keys
        .into_iter()
        .map(|key| {
            Ok(SortKey {
                expr: group_row_expr(&grouped, key.expr)?,
                ..key
            })
        })
        .collect::<Result<Vec<_>>>()?;
    first_row_per_group(FirstRowPerGroup {
        input: grouped,
        filters: Vec::new(),
        projection,
        partition_by,
        order_by: sort_keys.clone(),
        sort_keys,
    })
}
