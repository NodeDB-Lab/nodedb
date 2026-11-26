// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT ON` over the rows of one collection.
//!
//! The scan reads every stored field, so the ranking reads the keys and the
//! ORDER BY before the SELECT list narrows the rows. A tail ranks each
//! group's rows and a second tail keeps the first and projects the SELECT
//! list. The query's ORDER BY then sorts the kept rows.
//!
//! A WHERE subquery joins around the scan. The join keys each row's fields
//! `<table>.<column>`, so every clause over those rows names them that way.

use sqlparser::ast;

use super::subquery_wrap::wrap_subquery_joins;
use crate::error::{Result, SqlError};
use crate::planner::column_qualifiers::unqualify_columns;
use crate::planner::cp_projection::cp_entries_over_merged_rows;
use crate::planner::join::distinct_on::{FirstRowPerGroup, distinct_on_keys, first_row_per_group};
use crate::planner::select::convert_projection;
use crate::planner::subquery::SubqueryJoin;
use crate::resolver::columns::{ColumnNaming, ResolvedTable, TableScope};
use crate::temporal::TemporalScope;
use crate::types::{Filter, Projection, SqlPlan, WindowSpec};

/// A single-table SELECT with `DISTINCT ON`.
pub(super) struct ScanDistinctOn<'a> {
    pub table: &'a ResolvedTable,
    /// The WHERE filters over the stored rows.
    pub filters: Vec<Filter>,
    /// The SELECT list over the stored rows.
    pub projection: Vec<Projection>,
    /// The raw SELECT list.
    pub items: &'a [ast::SelectItem],
    /// The SELECT list's window functions, evaluated over every stored row.
    pub window_functions: Vec<WindowSpec>,
    /// The WHERE subqueries, joined around the scan.
    pub subquery_joins: Vec<SubqueryJoin>,
    /// The group key expressions.
    pub on: &'a [ast::Expr],
    /// The query's ORDER BY, which picks each group's first row.
    pub order_by: Option<&'a ast::OrderBy>,
    pub scope: &'a TableScope,
    pub temporal: TemporalScope,
    /// The names the table goes by: its name and its alias.
    pub qualifiers: &'a [&'a str],
}

/// The plan that keeps the first stored row of each `DISTINCT ON` group,
/// and the scope the query's ORDER BY names its rows in.
pub(super) fn plan_scan_distinct_on(args: ScanDistinctOn<'_>) -> Result<(SqlPlan, TableScope)> {
    let ScanDistinctOn {
        table,
        filters,
        projection,
        items,
        window_functions,
        subquery_joins,
        on,
        order_by,
        scope,
        temporal,
        qualifiers,
    } = args;
    let joined = !subquery_joins.is_empty();
    let (rows_scope, projection) = if joined {
        // The scan evaluates its windows before the join drops rows. WHERE
        // filters the rows a window reads, so that order answers wrongly.
        if !window_functions.is_empty() {
            return Err(SqlError::Unsupported {
                detail: "DISTINCT ON with a window function and a WHERE subquery; compute \
                         the window in a derived table and apply DISTINCT ON outside it"
                    .into(),
            });
        }
        let rows_scope = scope.clone().with_column_naming(ColumnNaming::JoinRow);
        let projection = cp_entries_over_merged_rows(convert_projection(items, &rows_scope)?);
        (rows_scope, projection)
    } else {
        (scope.clone(), projection)
    };
    let (mut partition_by, mut order_by) =
        distinct_on_keys(on, order_by, &projection, &rows_scope)?;
    // The stored rows carry their fields unqualified, and `t.a` names the
    // same key as `a`. The joined rows keep the qualifier.
    if !joined {
        for expr in &mut partition_by {
            unqualify_columns(expr, qualifiers);
        }
        for key in &mut order_by {
            unqualify_columns(&mut key.expr, qualifiers);
        }
    }
    let rules = crate::engine_rules::resolve_engine_rules(table.info.engine);
    let scan = rules.plan_scan(crate::engine_rules::ScanParams {
        collection: table.name.clone(),
        alias: table.alias.clone(),
        filters,
        // Every stored field reaches the ranking.
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions,
        indexes: table.info.indexes.clone(),
        temporal,
        bitemporal: table.info.bitemporal,
        has_auto_tier: table.info.has_auto_tier,
    })?;
    let plan = first_row_per_group(FirstRowPerGroup {
        input: wrap_subquery_joins(scan, subquery_joins),
        filters: Vec::new(),
        projection,
        partition_by,
        order_by,
        sort_keys: Vec::new(),
    })?;
    Ok((plan, rows_scope))
}
