// SPDX-License-Identifier: Apache-2.0

//! WHERE subqueries joined around a single-table read.
//!
//! An `IN` or `EXISTS` subquery becomes a semi or anti join, and a scalar
//! subquery becomes a scalar cross join. Each wraps the base read in turn.

use crate::planner::subquery::SubqueryJoin;
use crate::types::*;

/// `plan` wrapped in each of `joins`, innermost first.
///
/// The outermost scalar cross join takes the base scan's column-vs-column
/// filters as its own. Such a filter compares a scanned field with a
/// subquery's result. It evaluates only after every scalar join attaches
/// its value.
pub(super) fn wrap_subquery_joins(mut plan: SqlPlan, joins: Vec<SubqueryJoin>) -> SqlPlan {
    let moved = if joins.iter().any(|sq| sq.join_type == JoinType::ScalarCross) {
        take_column_ref_filters(&mut plan)
    } else {
        Vec::new()
    };
    wrap_subquery_joins_filtered(plan, joins, moved)
}

/// `plan` wrapped in each of `joins`, innermost first, with `filters`
/// applied to the joined rows.
///
/// The outermost scalar cross join holds `filters`, so each one reads every
/// scalar value. With no scalar join the outermost join holds them. With no
/// join at all a tail applies them.
pub(crate) fn wrap_subquery_joins_filtered(
    mut plan: SqlPlan,
    joins: Vec<SubqueryJoin>,
    mut filters: Vec<Filter>,
) -> SqlPlan {
    let holder = joins
        .iter()
        .rposition(|sq| sq.join_type == JoinType::ScalarCross)
        .or_else(|| joins.len().checked_sub(1));
    let Some(holder) = holder else {
        return crate::planner::join::joined_tail::with_filters(plan, filters);
    };
    for (position, sq) in joins.into_iter().enumerate() {
        let join_filters = if position == holder {
            std::mem::take(&mut filters)
        } else {
            Vec::new()
        };
        plan = SqlPlan::Join {
            left: Box::new(plan),
            right: Box::new(sq.inner_plan),
            on: sq.on,
            join_type: sq.join_type,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: join_filters,
        };
    }
    plan
}

/// Remove and return the column-vs-column filters of a base read. A plan
/// that is no single-relation read yields none.
fn take_column_ref_filters(plan: &mut SqlPlan) -> Vec<Filter> {
    let (SqlPlan::Scan { filters, .. }
    | SqlPlan::TimeseriesScan(TimeseriesScanPlan { filters, .. })
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { filters, .. })) = plan
    else {
        return Vec::new();
    };
    let mut moved = Vec::new();
    filters.retain(|f| {
        if has_column_ref_filter(&f.expr) {
            moved.push(f.clone());
            false
        } else {
            true
        }
    });
    moved
}

/// Check if a filter expression contains a column-vs-column comparison
/// (from scalar subquery rewriting). These filters must be evaluated
/// post-join, not pre-join, since one column comes from the subquery result.
fn has_column_ref_filter(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::Expr(sql_expr) => has_column_comparison(sql_expr),
        FilterExpr::And(filters) => filters.iter().any(|f| has_column_ref_filter(&f.expr)),
        FilterExpr::Or(filters) => filters.iter().any(|f| has_column_ref_filter(&f.expr)),
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. }
        | FilterExpr::Not(_) => false,
    }
}

fn has_column_comparison(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::BinaryOp { left, right, .. } => {
            let left_is_col = matches!(left.as_ref(), SqlExpr::Column { .. });
            let right_is_col = matches!(right.as_ref(), SqlExpr::Column { .. });
            if left_is_col && right_is_col {
                return true;
            }
            has_column_comparison(left) || has_column_comparison(right)
        }
        SqlExpr::Column { .. }
        | SqlExpr::Literal(_)
        | SqlExpr::Wildcard
        | SqlExpr::Subquery(_)
        | SqlExpr::UnaryOp { .. }
        | SqlExpr::Cast { .. }
        | SqlExpr::IsNull { .. }
        | SqlExpr::Function { .. }
        | SqlExpr::ArrayLiteral(_)
        | SqlExpr::Case { .. }
        | SqlExpr::InList { .. }
        | SqlExpr::Between { .. }
        | SqlExpr::Like { .. } => false,
    }
}
