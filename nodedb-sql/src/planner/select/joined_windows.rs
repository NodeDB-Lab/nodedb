// SPDX-License-Identifier: Apache-2.0

//! Window functions over one collection that subqueries join around.
//!
//! An `IN` or `EXISTS` subquery becomes a semi or anti join around the scan.
//! The join drops the rows the subquery rejects. A window reads only the
//! rows WHERE keeps, so it evaluates in a tail over the join's rows and never
//! in the scan. A star beside an evaluated entry projects in the same tail,
//! since a join evaluates no entry beside a star. So does DISTINCT, which
//! reads the projected rows. A SELECT-list scalar joins above the WHERE
//! joins, and the tail reads its value. The join keys each field
//! `<table>.<column>`, so the windows and the SELECT list name the fields
//! that way.

use sqlparser::ast;

use super::subquery_wrap::wrap_where_and_select_joins;
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::cp_projection::cp_entries_over_merged_rows;
use crate::planner::subquery::SubqueryJoin;
use crate::planner::window::{convert_windowed_projection, extract_window_functions};
use crate::resolver::columns::{ColumnNaming, ResolvedTable, TableScope};
use crate::temporal::TemporalScope;
use crate::types::{Filter, Projection, SqlPlan, WindowSpec};

/// A single-table SELECT with window functions and WHERE subqueries.
pub(super) struct WindowsOverJoinedRows<'a> {
    /// The SELECT, its qualifiers stripped.
    pub select: &'a ast::Select,
    pub functions: &'a FunctionRegistry,
    /// The scope over the one relation.
    pub scope: &'a TableScope,
    pub table: &'a ResolvedTable,
    /// The WHERE filters over the stored rows.
    pub filters: Vec<Filter>,
    /// The WHERE subqueries, joined around the scan.
    pub subquery_joins: Vec<SubqueryJoin>,
    /// The SELECT-list scalar subqueries, joined above the WHERE joins.
    pub select_joins: Vec<SubqueryJoin>,
    /// Whether the SELECT is `DISTINCT`.
    pub distinct: bool,
    pub temporal: TemporalScope,
}

/// The plan that evaluates the windows over the rows the WHERE subquery
/// joins keep, and the scope the query's ORDER BY names those rows in.
///
/// The scan reads every stored field and evaluates no window. A tail over
/// the join evaluates the windows, removes duplicates for `DISTINCT` and
/// projects the SELECT list.
pub(super) fn plan_windows_over_joined_rows(
    args: WindowsOverJoinedRows<'_>,
) -> Result<(SqlPlan, TableScope)> {
    let WindowsOverJoinedRows {
        select,
        functions,
        scope,
        table,
        filters,
        subquery_joins,
        select_joins,
        distinct,
        temporal,
    } = args;
    let clauses = joined_row_clauses(select, functions, scope)?;
    let rules = crate::engine_rules::resolve_engine_rules(table.info.engine);
    let scan = rules.plan_scan(crate::engine_rules::ScanParams {
        collection: table.name.clone(),
        alias: table.alias.clone(),
        filters,
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        indexes: table.info.indexes.clone(),
        temporal,
        bitemporal: table.info.bitemporal,
        has_auto_tier: table.info.has_auto_tier,
    })?;
    let plan = window_tail(
        wrap_where_and_select_joins(scan, subquery_joins, select_joins),
        clauses.window_functions,
        clauses.projection,
        distinct,
    );
    Ok((plan, clauses.scope))
}

/// The clauses of a SELECT over the rows of a WHERE subquery join.
pub(super) struct JoinedRowClauses {
    /// The scope naming each field by its joined-row key.
    pub scope: TableScope,
    /// The SELECT list over the joined rows.
    pub projection: Vec<Projection>,
    /// The SELECT list's window functions over the joined rows.
    pub window_functions: Vec<WindowSpec>,
}

/// The SELECT list and the window functions of `select`, resolved over the
/// rows a WHERE subquery join emits around the one relation of `scope`.
pub(super) fn joined_row_clauses(
    select: &ast::Select,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<JoinedRowClauses> {
    let rows_scope = scope.clone().with_column_naming(ColumnNaming::JoinRow);
    let projection = cp_entries_over_merged_rows(convert_windowed_projection(
        &select.projection,
        &rows_scope,
    )?);
    let window_functions = extract_window_functions(select, functions, &rows_scope)?;
    Ok(JoinedRowClauses {
        scope: rows_scope,
        projection,
        window_functions,
    })
}

/// A tail over the joined rows `joined` that evaluates `window_functions`
/// and projects `projection`, removing duplicate rows when `distinct` holds.
/// `joined` returns unchanged when the tail has nothing to do.
pub(super) fn window_tail(
    joined: SqlPlan,
    window_functions: Vec<WindowSpec>,
    projection: Vec<Projection>,
    distinct: bool,
) -> SqlPlan {
    let keeps_every_field = projection.iter().all(|p| matches!(p, Projection::Star));
    if window_functions.is_empty() && keeps_every_field && !distinct {
        return joined;
    }
    SqlPlan::Subquery {
        input: Box::new(joined),
        filters: Vec::new(),
        projection,
        window_functions,
        sort_keys: Vec::new(),
        offset: 0,
        distinct,
        limit: None,
    }
}
