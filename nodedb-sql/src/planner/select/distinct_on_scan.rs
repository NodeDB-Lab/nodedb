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
//! The join drops the rows WHERE rejects, so the SELECT list's windows
//! evaluate in a tail over the joined rows, before the ranking.

use sqlparser::ast;

use super::joined_windows::{JoinedRowClauses, joined_row_clauses, window_tail};
use super::subquery_wrap::wrap_where_and_select_joins;
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::column_qualifiers::unqualify_columns;
use crate::planner::join::distinct_on::{FirstRowPerGroup, distinct_on_keys, first_row_per_group};
use crate::planner::subquery::SubqueryJoin;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::temporal::TemporalScope;
use crate::types::{Filter, Projection, SqlExpr, SqlPlan, WindowSpec};

/// A single-table SELECT with `DISTINCT ON`.
pub(super) struct ScanDistinctOn<'a> {
    pub table: &'a ResolvedTable,
    /// The WHERE filters over the stored rows.
    pub filters: Vec<Filter>,
    /// The SELECT list over the stored rows.
    pub projection: Vec<Projection>,
    /// The SELECT whose list, windows and WHERE subqueries plan here.
    pub select: &'a ast::Select,
    pub functions: &'a FunctionRegistry,
    /// The SELECT list's window functions over the stored rows.
    pub window_functions: Vec<WindowSpec>,
    /// The WHERE subqueries, joined around the scan.
    pub subquery_joins: Vec<SubqueryJoin>,
    /// The SELECT-list scalar subqueries, joined above the WHERE joins.
    pub select_joins: Vec<SubqueryJoin>,
    /// The group key expressions.
    pub on: &'a [ast::Expr],
    /// The query's ORDER BY, which picks each group's first row.
    pub order_by: Option<&'a ast::OrderBy>,
    pub scope: &'a TableScope,
    pub temporal: TemporalScope,
    /// The name the table goes by: its alias, else its name.
    pub qualifiers: &'a [&'a str],
}

/// The plan that keeps the first stored row of each `DISTINCT ON` group,
/// and the scope the query's ORDER BY names its rows in.
pub(super) fn plan_scan_distinct_on(args: ScanDistinctOn<'_>) -> Result<(SqlPlan, TableScope)> {
    let ScanDistinctOn {
        table,
        filters,
        projection,
        select,
        functions,
        window_functions,
        subquery_joins,
        select_joins,
        on,
        order_by,
        scope,
        temporal,
        qualifiers,
    } = args;
    let joined = !subquery_joins.is_empty() || !select_joins.is_empty();
    // Over joined rows the windows move from the scan to a tail over the
    // join, so they read only the rows WHERE keeps.
    let (rows_scope, projection, tail_windows, scan_windows) = if joined {
        let JoinedRowClauses {
            scope: rows_scope,
            projection,
            window_functions: tail_windows,
        } = joined_row_clauses(select, functions, scope)?;
        (rows_scope, projection, tail_windows, Vec::new())
    } else {
        (scope.clone(), projection, Vec::new(), window_functions)
    };
    // One of the two lists is empty. The ranking reads the other one's
    // values as columns.
    let ranked_windows = if joined { &tail_windows } else { &scan_windows };
    let (mut partition_by, mut order_by) =
        distinct_on_keys(on, order_by, &projection, ranked_windows, &rows_scope)?;
    let projection = read_window_values(projection, ranked_windows);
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
        window_functions: scan_windows,
        indexes: table.info.indexes.clone(),
        temporal,
        bitemporal: table.info.bitemporal,
        has_auto_tier: table.info.has_auto_tier,
    })?;
    // The window tail keeps every joined field beside each window's value.
    let input = window_tail(
        wrap_where_and_select_joins(scan, subquery_joins, select_joins),
        tail_windows,
        vec![Projection::Star],
        false,
    );
    let plan = first_row_per_group(FirstRowPerGroup {
        input,
        filters: Vec::new(),
        projection,
        partition_by,
        order_by,
        sort_keys: Vec::new(),
    })?;
    Ok((plan, rows_scope))
}

/// `projection` with each window entry reading the value its window wrote.
///
/// The windows evaluate below the ranking, so the kept rows hold each
/// window's value under its alias. A window call never evaluates per row.
fn read_window_values(projection: Vec<Projection>, windows: &[WindowSpec]) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|entry| match entry {
            Projection::Computed { alias, .. }
                if windows.iter().any(|spec| spec.alias == alias) =>
            {
                Projection::Computed {
                    expr: SqlExpr::Column {
                        table: None,
                        name: alias.clone(),
                    },
                    alias,
                }
            }
            Projection::Computed { .. }
            | Projection::CpComputed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => entry,
        })
        .collect()
}
