// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT` and `DISTINCT ON` over a join's merged rows.
//!
//! `DISTINCT ON (k, ...)` keeps the first row of each `k` group in ORDER BY
//! order. A tail numbers each group's rows with `row_number()` over that
//! order, and a second tail keeps the rows numbered 1 and projects the
//! SELECT list. The query's ORDER BY then sorts the kept rows.

use sqlparser::ast::{self, Select};

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// The row key the group row number is written under. It starts with NUL,
/// which no wire identifier holds, so it never meets a stored column.
const GROUP_ROW_KEY: &str = "\0distinct_on_row";

/// How a SELECT removes duplicate rows.
pub(crate) enum SelectDistinct<'a> {
    /// No DISTINCT, or `ALL`.
    None,
    /// `DISTINCT`: every projected column is the key.
    All,
    /// `DISTINCT ON (...)`: these expressions are the key.
    On(&'a [ast::Expr]),
}

/// How `select` removes duplicate rows.
pub(crate) fn select_distinct(select: &Select) -> Result<SelectDistinct<'_>> {
    match &select.distinct {
        None | Some(ast::Distinct::All) => Ok(SelectDistinct::None),
        Some(ast::Distinct::Distinct) => Ok(SelectDistinct::All),
        Some(ast::Distinct::On(exprs)) if exprs.is_empty() => Err(SqlError::Parse {
            detail: "DISTINCT ON takes at least one expression".into(),
        }),
        Some(ast::Distinct::On(exprs)) => Ok(SelectDistinct::On(exprs)),
    }
}

/// A `DISTINCT ON` over merged rows.
pub(crate) struct DistinctOn<'a> {
    /// The plan emitting every merged field.
    pub input: SqlPlan,
    /// Filters over the merged rows, applied before the groups form.
    pub filters: Vec<Filter>,
    /// The SELECT list, naming fields by their merged-row qualifier.
    pub projection: Vec<Projection>,
    /// The group key expressions.
    pub on: &'a [ast::Expr],
    /// The query's ORDER BY, which picks each group's first row.
    pub order_by: Option<&'a ast::OrderBy>,
    /// The scope naming fields by their merged-row qualifier.
    pub scope: &'a TableScope,
}

/// The plan that keeps the first row of each `DISTINCT ON` group.
pub(crate) fn plan_distinct_on(distinct: DistinctOn<'_>) -> Result<SqlPlan> {
    let DistinctOn {
        input,
        filters,
        projection,
        on,
        order_by,
        scope,
    } = distinct;
    let partition_by = on
        .iter()
        .map(|expr| convert_expr(expr, &ColumnScope::Relations(scope)))
        .collect::<Result<Vec<_>>>()?;
    let order_by = match order_by.map(|o| &o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => {
            crate::planner::sort::convert_sort_keys(exprs, scope)?
        }
        Some(ast::OrderByKind::All(_)) | None => Vec::new(),
    };
    let ranked = SqlPlan::Subquery {
        input: Box::new(input),
        filters,
        // A star keeps every merged field beside the row number.
        projection: vec![Projection::Star],
        window_functions: vec![WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by,
            order_by,
            alias: GROUP_ROW_KEY.into(),
            frame: nodedb_query::WindowFrame::default(),
        }],
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    Ok(SqlPlan::Subquery {
        input: Box::new(ranked),
        filters: vec![Filter {
            expr: FilterExpr::Comparison {
                field: GROUP_ROW_KEY.into(),
                op: CompareOp::Eq,
                value: SqlValue::Int(1),
            },
        }],
        projection,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    })
}
