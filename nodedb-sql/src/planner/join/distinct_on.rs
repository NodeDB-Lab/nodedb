// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT` and `DISTINCT ON` over a join's merged rows, and the shared
//! `DISTINCT ON` ranking.
//!
//! `DISTINCT ON (k, ...)` keeps the first row of each `k` group in ORDER BY
//! order. A tail numbers each group's rows with `row_number()` over that
//! order, and a second tail keeps the rows numbered 1 and projects the
//! SELECT list. The query's ORDER BY then sorts the kept rows. The same
//! tails rank the rows of one collection and the groups of a GROUP BY.

use sqlparser::ast::{self, Select};

use crate::error::{Result, SqlError};
use crate::planner::select::sort_by_computed_expressions;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// The row key the group row number is written under. It is a working key,
/// so it never meets a stored column and a star never returns it.
const GROUP_ROW_KEY: &str = "\0\0distinct_on_row";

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
    let (partition_by, order_by) = distinct_on_keys(on, order_by, &projection, &[], scope)?;
    first_row_per_group(FirstRowPerGroup {
        input,
        filters,
        projection,
        partition_by,
        order_by,
        sort_keys: Vec::new(),
    })
}

/// The group keys `on` and the ranking `order_by` of a `DISTINCT ON`, over
/// the rows `scope` names.
///
/// Both resolve a SELECT-list alias as ORDER BY does. The ranking reads the
/// rows before the SELECT list `projection` evaluates, so a key on a
/// computed alias ranks by the entry's expression. A key on the alias of one
/// of `window_functions` stays a column: the window fills it before the
/// ranking runs.
pub(crate) fn distinct_on_keys(
    on: &[ast::Expr],
    order_by: Option<&ast::OrderBy>,
    projection: &[Projection],
    window_functions: &[WindowSpec],
    scope: &TableScope,
) -> Result<(Vec<SqlExpr>, Vec<SortKey>)> {
    let key_scope = scope.with_output_names(projection.iter().filter_map(|p| match p {
        Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
            Some(alias.clone())
        }
        Projection::Column(_) | Projection::Star | Projection::QualifiedStar(_) => None,
    }));
    let partition_by = on
        .iter()
        .map(|expr| convert_expr(expr, &ColumnScope::Relations(&key_scope)))
        .collect::<Result<Vec<_>>>()?;
    let partition_by = output_alias_exprs(partition_by, projection, window_functions, scope)?;
    let order_by = match order_by.map(|o| &o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => {
            crate::planner::sort::convert_sort_keys(exprs, &key_scope)?
        }
        Some(ast::OrderByKind::All(_)) | None => Vec::new(),
    };
    let order_by = sort_by_computed_expressions(order_by, projection, window_functions, scope)?;
    Ok((partition_by, order_by))
}

/// `exprs` with each bare name of a computed SELECT-list entry replaced by
/// the entry's expression. Each runs through the ORDER BY alias rule as an
/// ascending sort key, and only its expression is kept.
fn output_alias_exprs(
    exprs: Vec<SqlExpr>,
    projection: &[Projection],
    window_functions: &[WindowSpec],
    scope: &TableScope,
) -> Result<Vec<SqlExpr>> {
    let keys = exprs
        .into_iter()
        .map(|expr| SortKey {
            expr,
            ascending: true,
            nulls_first: false,
        })
        .collect();
    Ok(
        sort_by_computed_expressions(keys, projection, window_functions, scope)?
            .into_iter()
            .map(|key| key.expr)
            .collect(),
    )
}

/// The rows a `DISTINCT ON` ranks, and how it ranks and sorts them.
pub(crate) struct FirstRowPerGroup {
    /// The plan emitting every field the keys and the SELECT list read.
    pub input: SqlPlan,
    /// Filters over the input rows, applied before the groups form.
    pub filters: Vec<Filter>,
    /// The SELECT list over the input rows.
    pub projection: Vec<Projection>,
    /// The group key expressions over the input rows.
    pub partition_by: Vec<SqlExpr>,
    /// The ORDER BY over the input rows, which picks each group's first row.
    pub order_by: Vec<SortKey>,
    /// The keys the kept rows sort by before the SELECT list projects them.
    pub sort_keys: Vec<SortKey>,
}

/// The plan that keeps the first row of each group of `rows`.
///
/// The group keys must match the leftmost ORDER BY keys, in any order. A
/// mismatch is SQLSTATE `42P10`, as in PostgreSQL. With no ORDER BY each
/// group keeps any one row.
pub(crate) fn first_row_per_group(rows: FirstRowPerGroup) -> Result<SqlPlan> {
    let FirstRowPerGroup {
        input,
        filters,
        projection,
        partition_by,
        order_by,
        sort_keys,
    } = rows;
    check_leading_order(&partition_by, &order_by)?;
    let ranked = SqlPlan::Subquery {
        input: Box::new(input),
        filters,
        // A star keeps every input field beside the row number.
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
        sort_keys,
        offset: 0,
        distinct: false,
        limit: None,
    })
}

/// Refuse `DISTINCT ON` keys that do not match the leftmost ORDER BY keys.
///
/// The ORDER BY keys that are group keys must come first. Every group key
/// absent from ORDER BY is allowed only when no ORDER BY key precedes it
/// that is not a group key. `SqlExpr` has no `PartialEq`, so keys compare by
/// their `Debug` rendering. Both sides pass through `convert_expr`.
fn check_leading_order(partition_by: &[SqlExpr], order_by: &[SortKey]) -> Result<()> {
    if order_by.is_empty() {
        return Ok(());
    }
    let group_keys: Vec<String> = partition_by.iter().map(|e| format!("{e:?}")).collect();
    let mut covered = vec![false; group_keys.len()];
    let mut skipped = false;
    for key in order_by {
        let rendered = format!("{:?}", key.expr);
        let mut is_group_key = false;
        for (index, group_key) in group_keys.iter().enumerate() {
            if *group_key == rendered {
                is_group_key = true;
                covered[index] = true;
            }
        }
        if !is_group_key {
            skipped = true;
        } else if skipped {
            return Err(on_order_mismatch());
        }
    }
    if skipped && covered.iter().any(|c| !c) {
        return Err(on_order_mismatch());
    }
    Ok(())
}

fn on_order_mismatch() -> SqlError {
    SqlError::InvalidColumnReference {
        detail: "SELECT DISTINCT ON expressions must match initial ORDER BY expressions".into(),
        secondary: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn key(name: &str) -> SortKey {
        SortKey {
            expr: column(name),
            ascending: true,
            nulls_first: false,
        }
    }

    #[test]
    fn the_group_row_key_is_a_working_key() {
        assert!(nodedb_query::working_field::is_working_field(GROUP_ROW_KEY));
    }

    #[test]
    fn group_keys_must_lead_the_order_by() {
        let on = [column("a"), column("b")];
        for order in [
            vec![key("a")],
            vec![key("a"), key("b"), key("c")],
            vec![key("b"), key("a")],
            Vec::new(),
        ] {
            assert!(check_leading_order(&on, &order).is_ok(), "{order:?}");
        }
        for order in [
            vec![key("c"), key("a")],
            vec![key("a"), key("c"), key("b")],
            vec![key("a"), key("c")],
        ] {
            assert!(
                matches!(
                    check_leading_order(&on, &order),
                    Err(SqlError::InvalidColumnReference { .. })
                ),
                "{order:?}"
            );
        }
    }
}
