// SPDX-License-Identifier: Apache-2.0

//! The SELECT body's clauses over a join's merged rows.
//!
//! A join chain, a LATERAL join, or both emit merged rows keyed
//! `qualifier.column`. WHERE subqueries become semi, anti or cross joins over
//! those rows. The rest of WHERE, the SELECT list, DISTINCT, DISTINCT ON,
//! GROUP BY and aggregates read them. A join holds its own filters and
//! SELECT list. Any other plan takes a tail that applies them.

use sqlparser::ast::{self, Select};

use super::distinct_on::{DistinctOn, SelectDistinct, plan_distinct_on, select_distinct};
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::TableScope;
use crate::types::*;

/// A SELECT body over the merged rows of `plan`.
pub(crate) struct JoinedSelect<'a> {
    pub select: &'a Select,
    /// The join chain the FROM clause plans to.
    pub plan: SqlPlan,
    /// The FROM scope, naming fields by their merged-row qualifier.
    pub scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
    /// The query's ORDER BY, which DISTINCT ON ranks each group's rows by.
    pub order_by: Option<&'a ast::OrderBy>,
}

/// Apply the SELECT body's clauses to the merged rows of `joined.plan`.
pub(crate) fn finish_joined_select(joined: JoinedSelect<'_>) -> Result<SqlPlan> {
    let JoinedSelect {
        select,
        plan,
        scope,
        catalog,
        functions,
        temporal,
        order_by,
    } = joined;
    // The rest of WHERE resolves a scalar subquery's value by its name.
    let (subquery_joins, effective_where, where_scope) = match &select.selection {
        Some(expr) => {
            let extraction = crate::planner::subquery::extract_subqueries(
                expr, scope, catalog, functions, temporal,
            )?;
            (
                extraction.joins,
                extraction.remaining_where,
                extraction.where_scope,
            )
        }
        None => (Vec::new(), None, scope.clone()),
    };
    let projection = crate::planner::cp_projection::cp_entries_over_merged_rows(
        crate::planner::select::convert_projection(&select.projection, scope)?,
    );
    let filters = match &effective_where {
        Some(expr) => crate::planner::select::convert_where_to_filters(expr, &where_scope)?,
        None => Vec::new(),
    };
    // A WHERE conjunct that reads no scalar subquery's value holds on the
    // joined FROM rows, below every subquery join. The joins, and a scalar
    // left join's per-row cardinality check, then see only the rows it
    // keeps. The conjuncts that read a scalar value apply after every join.
    let (plan, filters) = if subquery_joins.is_empty() {
        (plan, filters)
    } else {
        let (outer_only, reading) = crate::planner::select::split_scalar_reading_filters(filters);
        (with_filters(plan, outer_only), reading)
    };
    let plan =
        crate::planner::select::wrap_subquery_joins_filtered(plan, subquery_joins, Vec::new());

    if crate::planner::select::has_aggregation(select, functions) {
        // The WHERE predicates filter the joined rows before grouping. A join
        // aggregate is always the generic aggregate, so ORDER BY need not be
        // inspected for aggregates of its own.
        let input = with_filters(plan, filters);
        let clauses = crate::planner::aggregate_clauses::plan_aggregate_clauses(
            select,
            None,
            &[],
            scope,
            functions,
        )?;
        return Ok(SqlPlan::Aggregate {
            input: Box::new(input),
            group_by: clauses.group_by,
            group_by_aliases: clauses.group_by_aliases,
            output_order: clauses.output_order,
            aggregates: clauses.aggregates,
            having: clauses.having,
            limit: crate::planner::aggregate::AGGREGATE_NO_LIMIT,
            grouping_sets: clauses.grouping_sets,
            sort_keys: Vec::new(),
        });
    }

    match select_distinct(select)? {
        SelectDistinct::None => Ok(with_select_list(plan, projection, filters, false)),
        SelectDistinct::All => Ok(with_select_list(plan, projection, filters, true)),
        SelectDistinct::On(on) => plan_distinct_on(DistinctOn {
            input: plan,
            filters,
            projection,
            on,
            order_by,
            scope,
        }),
    }
}

/// `plan` with `filters` applied to its rows. A join holds them itself.
pub(crate) fn with_filters(mut plan: SqlPlan, filters: Vec<Filter>) -> SqlPlan {
    if filters.is_empty() {
        return plan;
    }
    if let SqlPlan::Join {
        filters: own_filters,
        ..
    } = &mut plan
    {
        own_filters.extend(filters);
        return plan;
    }
    SqlPlan::Subquery {
        input: Box::new(plan),
        filters,
        projection: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }
}

/// `plan` with `filters`, the SELECT list `projection` and `distinct`
/// applied. A join without DISTINCT holds the list itself, unless the list
/// holds a star beside an evaluated entry. DISTINCT, that list, and any
/// plan other than a join, take a tail.
fn with_select_list(
    mut plan: SqlPlan,
    projection: Vec<Projection>,
    filters: Vec<Filter>,
    distinct: bool,
) -> SqlPlan {
    if !distinct
        && !crate::planner::cp_projection::star_beside_evaluated(&projection)
        && let SqlPlan::Join {
            projection: own_projection,
            filters: own_filters,
            ..
        } = &mut plan
    {
        *own_projection = projection;
        own_filters.extend(filters);
        return plan;
    }
    SqlPlan::Subquery {
        input: Box::new(plan),
        filters,
        projection,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct,
        limit: None,
    }
}
