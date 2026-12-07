// SPDX-License-Identifier: Apache-2.0

//! `EXISTS` / `NOT EXISTS` lowered to a semi / anti join.
//!
//! The inner query becomes the build side. Each AND-ed equality that links an
//! outer relation to an inner one becomes a probe key; every other conjunct
//! stays a local predicate on the inner scan.

use sqlparser::ast::{self, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::ast_helpers::rebuild_and_expr;
use crate::planner::select::{convert_projection, plan_query};
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::correlate::{SubqueryForm, split_correlation};
use super::extract::SubqueryJoin;

const SET_OPERATION: &str = "EXISTS over a set operation (UNION / INTERSECT / EXCEPT) \
     is not supported; wrap the set operation in a derived table and select from that";

/// Plan `EXISTS (SELECT ... )` as a semi join, `NOT EXISTS` as an anti join.
///
/// `outer` is the enclosing query's scope. The inner FROM clause resolves
/// nested inside it, so a qualifier naming no inner relation reaches the outer
/// query instead of erroring as an unknown relation.
pub(super) fn plan_exists_subquery(
    subquery: &ast::Query,
    negated: bool,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SubqueryJoin> {
    let SetExpr::Select(select) = &*subquery.body else {
        return Err(SqlError::Unsupported {
            detail: SET_OPERATION.into(),
        });
    };

    let body = split_correlation(
        select,
        outer,
        SubqueryForm::Exists,
        catalog,
        functions,
        temporal,
    )?;

    // A correlated EXISTS evaluates per outer row. A global OFFSET cannot skip
    // rows per correlation group without per-group ranking; FETCH cannot bound
    // per outer row either. A positive LIMIT with no OFFSET tests at least one
    // match per group, which gives the same result with no global LIMIT (leaving
    // a global LIMIT 1 would drop matches for every other outer row). LIMIT 0
    // always matches zero rows globally and per group.
    let drop_positive_limit = if body.is_correlated() {
        super::correlated_side::refuse_fetch(subquery, SubqueryForm::Exists)?;
        let (limit, offset) = super::correlated_side::query_bounds(subquery)?;
        if offset > 0 {
            return Err(SqlError::FeatureNotSupported {
                detail: "OFFSET inside EXISTS that reads the outer query is not supported".into(),
            });
        }
        limit.is_some_and(|n| n >= 1)
    } else {
        false
    };

    // EXISTS discards the projected values. The conversion still runs so a
    // column the inner SELECT list names but no relation declares is rejected.
    let nested = body.local_scope.clone().nested_in(outer.clone());
    convert_projection(&select.projection, &nested)?;

    let inner_plan = plan_local_query(
        subquery,
        select,
        body.local_conjuncts,
        drop_positive_limit,
        catalog,
        functions,
        temporal,
    )?;

    Ok(SubqueryJoin {
        on: body.on,
        outer_fields: body.outer_fields,
        inner_plan,
        join_type: if negated {
            JoinType::Anti
        } else {
            JoinType::Semi
        },
        condition: None,
    })
}

/// Plan the inner query carrying only its local predicates.
///
/// The projection widens to `*`: EXISTS ignores the values, but the scan must
/// still carry the correlation key columns for the join probe.
fn plan_local_query(
    subquery: &ast::Query,
    select: &ast::Select,
    local_conjuncts: Vec<ast::Expr>,
    drop_positive_limit: bool,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SqlPlan> {
    let mut inner_select = select.clone();
    inner_select.projection = vec![ast::SelectItem::Wildcard(
        ast::WildcardAdditionalOptions::default(),
    )];
    inner_select.selection = if local_conjuncts.is_empty() {
        None
    } else {
        Some(rebuild_and_expr(local_conjuncts))
    };

    let mut inner_query = subquery.clone();
    *inner_query.body = SetExpr::Select(Box::new(inner_select));
    if drop_positive_limit {
        inner_query.limit_clause = None;
    }
    plan_query(&inner_query, catalog, functions, temporal)
}
