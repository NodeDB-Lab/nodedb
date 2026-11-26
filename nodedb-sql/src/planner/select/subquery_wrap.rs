// SPDX-License-Identifier: Apache-2.0

//! WHERE subqueries joined around a single-table read.
//!
//! An `IN` or `EXISTS` subquery becomes a semi or anti join, and a scalar
//! subquery becomes a cross join. Each wraps the base read in turn.

use crate::planner::subquery::SubqueryJoin;
use crate::types::*;

/// `plan` wrapped in each of `joins`, innermost first.
///
/// A cross join (a scalar subquery) takes the base scan's column-vs-column
/// filters as its own. Such a filter compares a scanned field with the
/// subquery's result, so it evaluates only after the join merges both sides.
pub(super) fn wrap_subquery_joins(mut plan: SqlPlan, joins: Vec<SubqueryJoin>) -> SqlPlan {
    for sq in joins {
        let join_filters = if sq.join_type == JoinType::Cross {
            if let SqlPlan::Scan {
                ref mut filters, ..
            } = plan
            {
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
            } else {
                Vec::new()
            }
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
