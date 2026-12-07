// SPDX-License-Identifier: Apache-2.0

//! WHERE and SELECT-list subqueries joined around a single-table read.
//!
//! An `IN` or `EXISTS` subquery becomes a semi or anti join, and a scalar
//! subquery becomes a scalar cross join, or a scalar left join when it is
//! correlated. Each wraps the base read in turn. A SELECT-list scalar joins
//! above every WHERE join.

use nodedb_query::working_field::is_working_field;

use crate::planner::subquery::SubqueryJoin;
use crate::types::*;

/// `plan` wrapped in each of `joins`, innermost first.
///
/// The outermost scalar join takes the AND conjuncts of the base scan's
/// filters that read a scalar's working key. They evaluate only after every
/// scalar join attaches its value. Every other conjunct stays on the scan,
/// so the joins, and a scalar left join's per-row cardinality check, see
/// only the rows it keeps.
pub(super) fn wrap_subquery_joins(mut plan: SqlPlan, joins: Vec<SubqueryJoin>) -> SqlPlan {
    let moved = if joins.iter().any(|sq| attaches_scalar(sq.join_type)) {
        take_scalar_reading_filters(&mut plan)
    } else {
        Vec::new()
    };
    wrap_subquery_joins_filtered(plan, joins, moved)
}

/// `plan` wrapped in the WHERE subquery joins `where_joins`, then in the
/// SELECT-list scalar joins `select_joins` above them.
///
/// Every WHERE conjunct holds below the SELECT-list joins. A scalar left
/// join's per-row cardinality check then sees only the rows WHERE keeps, as
/// PostgreSQL evaluates a SELECT-list subquery only for an output row.
pub(super) fn wrap_where_and_select_joins(
    plan: SqlPlan,
    where_joins: Vec<SubqueryJoin>,
    select_joins: Vec<SubqueryJoin>,
) -> SqlPlan {
    let plan = wrap_subquery_joins(plan, where_joins);
    wrap_subquery_joins_filtered(plan, select_joins, Vec::new())
}

/// `filters` split by AND conjunct into the conjuncts that read no scalar
/// subquery's value and those that read one. The first set holds on the
/// outer rows before any subquery join. The second holds only after the
/// scalar joins attach their values.
pub(crate) fn split_scalar_reading_filters(filters: Vec<Filter>) -> (Vec<Filter>, Vec<Filter>) {
    let mut outer_only = Vec::new();
    let mut reading = Vec::new();
    for filter in filters {
        let mut conjuncts = Vec::new();
        filter_conjuncts(filter, &mut conjuncts);
        for conjunct in conjuncts {
            if reads_working_field(&conjunct.expr) {
                reading.push(conjunct);
            } else {
                outer_only.push(conjunct);
            }
        }
    }
    (outer_only, reading)
}

/// The AND conjuncts of `filter`, in order.
fn filter_conjuncts(filter: Filter, out: &mut Vec<Filter>) {
    match filter.expr {
        FilterExpr::And(parts) => {
            for part in parts {
                filter_conjuncts(part, out);
            }
        }
        FilterExpr::Expr(expr) => expr_conjuncts(expr, out),
        other @ (FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. }
        | FilterExpr::Or(_)
        | FilterExpr::Not(_)) => out.push(Filter { expr: other }),
    }
}

/// The AND conjuncts of the expression filter `expr`, each its own filter.
fn expr_conjuncts(expr: SqlExpr, out: &mut Vec<Filter>) {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            expr_conjuncts(*left, out);
            expr_conjuncts(*right, out);
        }
        other => out.push(Filter {
            expr: FilterExpr::Expr(other),
        }),
    }
}

/// Whether a join of `join_type` attaches a scalar subquery's value to its
/// outer rows.
fn attaches_scalar(join_type: JoinType) -> bool {
    match join_type {
        JoinType::ScalarCross | JoinType::ScalarLeft => true,
        JoinType::Inner
        | JoinType::Left
        | JoinType::Right
        | JoinType::Full
        | JoinType::Semi
        | JoinType::Anti
        | JoinType::AntiNullAware
        | JoinType::AntiNullAwareCorrelated
        | JoinType::Cross => false,
    }
}

/// `plan` wrapped in each of `joins`, innermost first, with `filters`
/// applied to the joined rows.
///
/// The outermost scalar join holds `filters`, so each one reads every
/// scalar value. With no scalar join the outermost join holds them. With no
/// join at all a tail applies them.
pub(crate) fn wrap_subquery_joins_filtered(
    mut plan: SqlPlan,
    joins: Vec<SubqueryJoin>,
    mut filters: Vec<Filter>,
) -> SqlPlan {
    let holder = joins
        .iter()
        .rposition(|sq| attaches_scalar(sq.join_type))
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
            condition: sq.condition,
            limit: None,
            projection: Vec::new(),
            filters: join_filters,
        };
    }
    plan
}

/// Remove and return the filter conjuncts of a base read that read a
/// scalar subquery's value. A plan that is no single-relation read yields
/// none.
fn take_scalar_reading_filters(plan: &mut SqlPlan) -> Vec<Filter> {
    let (SqlPlan::Scan { filters, .. }
    | SqlPlan::TimeseriesScan(TimeseriesScanPlan { filters, .. })
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { filters, .. })) = plan
    else {
        return Vec::new();
    };
    let (outer_only, reading) = split_scalar_reading_filters(std::mem::take(filters));
    *filters = outer_only;
    reading
}

/// Whether a filter reads a working key, such as a scalar subquery's value
/// or its presence marker. Only a join attaches such a key.
fn reads_working_field(expr: &FilterExpr) -> bool {
    match expr {
        FilterExpr::Comparison { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Between { field, .. }
        | FilterExpr::IsNull { field }
        | FilterExpr::IsNotNull { field } => is_working_field(field),
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            filters.iter().any(|f| reads_working_field(&f.expr))
        }
        FilterExpr::Not(inner) => reads_working_field(&inner.expr),
        FilterExpr::Expr(sql_expr) => expr_reads_working_field(sql_expr),
    }
}

/// Whether any column `expr` reads is a working key.
fn expr_reads_working_field(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Column { table, name } => {
            is_working_field(name) || table.as_deref().is_some_and(is_working_field)
        }
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            expr_reads_working_field(left) || expr_reads_working_field(right)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => expr_reads_working_field(expr),
        SqlExpr::Function { args, .. } => args.iter().any(expr_reads_working_field),
        SqlExpr::ArrayLiteral(items) => items.iter().any(expr_reads_working_field),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_reads_working_field)
                || when_then
                    .iter()
                    .any(|(w, t)| expr_reads_working_field(w) || expr_reads_working_field(t))
                || else_expr.as_deref().is_some_and(expr_reads_working_field)
        }
        SqlExpr::InList { expr, list, .. } => {
            expr_reads_working_field(expr) || list.iter().any(expr_reads_working_field)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            expr_reads_working_field(expr)
                || expr_reads_working_field(low)
                || expr_reads_working_field(high)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            expr_reads_working_field(expr) || expr_reads_working_field(pattern)
        }
        SqlExpr::Literal(_) | SqlExpr::Wildcard | SqlExpr::Subquery(_) => false,
    }
}
