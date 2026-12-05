// SPDX-License-Identifier: Apache-2.0

//! Functional dependency expansion for PRIMARY KEY GROUP BY keys.
//!
//! When a relation's full primary key is grouped in `GROUP BY` (and active in
//! every grouping set for single-version scans), every other column of that
//! relation is functionally determined by its key. Columns of that relation
//! referenced outside aggregate arguments in `SELECT`, `HAVING`, and
//! `ORDER BY` are appended to `GROUP BY` so downstream clauses read one value
//! per group.

use std::collections::HashSet;
use std::ops::ControlFlow;

use nodedb_types::columnar::schema::is_reserved_bitemporal_column;
use sqlparser::ast::{self, Visit, Visitor};

use crate::aggregate_walk::{aggregate_call_name, is_aggregate_call};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::{normalize_ident, normalize_object_name_checked};
use crate::planner::select::select_output_aliases;
use crate::planner::subquery::SubqueryJoin;
use crate::resolver::columns::{BareColumn, ColumnNaming, ResolvedTable, TableScope};
use crate::resolver::expr::convert::identifier::is_zero_arg_keyword_function;
use crate::temporal::{TemporalScope, ValidTime};
use crate::types::{SqlExpr, SqlPlan};

/// Expand `group_by` (and any `grouping_sets`) with columns functionally
/// dependent on a relation's grouped primary key.
///
/// Must run after `group_by` and `grouping_sets` are constructed and before
/// `plan_having`, `extract_grouping_calls`, `compute_output_order`, and
/// `group_by_output_aliases` so HAVING and ORDER BY can read the injected keys
/// while `SELECT` output order keeps only explicitly projected items.
pub fn expand_group_by_pk_deps(
    select: &ast::Select,
    order_by: Option<&ast::OrderBy>,
    group_by: &mut Vec<SqlExpr>,
    grouping_sets: &mut Option<Vec<Vec<usize>>>,
    scope: &TableScope,
    functions: &FunctionRegistry,
    temporal: &TemporalScope,
) {
    if scans_multiple_versions(temporal) {
        return;
    }

    let pk_grouped = pk_grouped_tables(group_by, grouping_sets.as_deref(), scope);
    if pk_grouped.is_empty() {
        return;
    }

    let select_aliases: HashSet<String> = select_output_aliases(&select.projection)
        .into_iter()
        .collect();
    let mut deps = DepList::default();

    for item in &select.projection {
        collect_select_item_deps(
            item,
            scope,
            functions,
            &pk_grouped,
            &select_aliases,
            &mut deps,
        );
    }

    if let Some(having) = &select.having {
        collect_expr_deps(
            having,
            scope,
            functions,
            &pk_grouped,
            &select_aliases,
            true,
            &mut deps,
        );
    }

    if let Some(ast::OrderBy {
        kind: ast::OrderByKind::Expressions(exprs),
        ..
    }) = order_by
    {
        for order_expr in exprs {
            collect_expr_deps(
                &order_expr.expr,
                scope,
                functions,
                &pk_grouped,
                &select_aliases,
                true,
                &mut deps,
            );
        }
    }

    inject_dependent_columns(deps.deps, group_by, grouping_sets, scope);
}

/// Inject functionally-dependent outer columns referenced in correlated scalar
/// subqueries' `outer_fields` into a grouped plan's `group_by`.
///
/// Correlated scalar subqueries in `SELECT` are replaced with `NULL` before
/// `plan_aggregate_clauses`, so `expand_group_by_pk_deps` does not see their
/// correlation keys. Calling this before `plan_grouped_scalars` admits outer
/// columns that belong to a PK-grouped relation while leaving `output_order`
/// unchanged so injected keys stay hidden from `SELECT` output.
pub fn expand_scalar_outer_deps(
    plan: &mut SqlPlan,
    joins: &[SubqueryJoin],
    scope: &TableScope,
    temporal: &TemporalScope,
) {
    if joins.is_empty() || scans_multiple_versions(temporal) {
        return;
    }

    let SqlPlan::Aggregate {
        group_by,
        group_by_aliases,
        grouping_sets,
        ..
    } = plan
    else {
        return;
    };

    let pk_grouped = pk_grouped_tables(group_by, grouping_sets.as_deref(), scope);
    if pk_grouped.is_empty() {
        return;
    }

    let mut deps = DepList::default();

    for join in joins {
        for field in &join.outer_fields {
            let resolved = match field.rsplit_once('.') {
                Some((tref, col)) => scope
                    .table_by_ref(tref)
                    .filter(|table| pk_grouped.contains(table.ref_name()))
                    .filter(|_| scope.check_name(Some(tref), col).is_ok())
                    .map(|table| (table.ref_name(), col.to_string())),
                None => match scope.resolve_bare(field) {
                    Ok(BareColumn::Relation(table)) if pk_grouped.contains(table.ref_name()) => {
                        Some((table.ref_name(), field.clone()))
                    }
                    _ => None,
                },
            };
            if let Some((table, col)) = resolved {
                deps.record(table, col);
            }
        }
    }

    let before = group_by.len();
    inject_dependent_columns(deps.deps, group_by, grouping_sets, scope);
    if group_by.len() > before {
        group_by_aliases.resize(group_by.len(), None);
    }
}

/// True when the scan returns multiple versions for the same primary key.
fn scans_multiple_versions(temporal: &TemporalScope) -> bool {
    temporal.system_time.is_all_versions() || matches!(temporal.valid_time, ValidTime::Range(_, _))
}

/// Reference names of relations in `scope` whose full declared primary key is
/// present in `group_by` and active in every set of `grouping_sets`.
///
/// Uses `ColumnInfo::is_primary_key` rather than `CollectionInfo::primary_key`
/// so derived tables and subqueries (which keep `is_primary_key: false`) never
/// establish PK functional dependency.
fn pk_grouped_tables(
    group_by: &[SqlExpr],
    grouping_sets: Option<&[Vec<usize>]>,
    scope: &TableScope,
) -> HashSet<String> {
    scope
        .tables_in_order()
        .filter(|table| is_pk_grouped(table, group_by, grouping_sets, scope))
        .map(|table| table.ref_name().to_string())
        .collect()
}

fn is_pk_grouped(
    table: &ResolvedTable,
    group_by: &[SqlExpr],
    grouping_sets: Option<&[Vec<usize>]>,
    scope: &TableScope,
) -> bool {
    let mut pk_cols = table
        .info
        .columns
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| c.name.as_str())
        .peekable();
    if pk_cols.peek().is_none() {
        return false;
    }
    for pk in pk_cols {
        let Some(idx) = group_key_index_for_column(group_by, table, pk, scope) else {
            return false;
        };
        if let Some(sets) = grouping_sets
            && (sets.is_empty() || !sets.iter().all(|set| set.contains(&idx)))
        {
            return false;
        }
    }
    true
}

fn group_key_index_for_column(
    group_by: &[SqlExpr],
    table: &ResolvedTable,
    col_name: &str,
    scope: &TableScope,
) -> Option<usize> {
    group_by.iter().position(|key| {
        let SqlExpr::Column {
            table: key_table,
            name: key_name,
        } = key
        else {
            return false;
        };
        if key_name != col_name {
            return false;
        }
        match key_table.as_deref() {
            Some(qualifier) => qualifier == table.ref_name(),
            None => {
                scope.single_table().is_some()
                    || matches!(
                        scope.resolve_bare(col_name),
                        Ok(BareColumn::Relation(rel)) if rel.ref_name() == table.ref_name()
                    )
            }
        }
    })
}

fn key_expr_for_column(table: &ResolvedTable, col_name: &str, scope: &TableScope) -> SqlExpr {
    let qualifier = match scope.column_naming() {
        ColumnNaming::JoinRow => table.row_qualifier().map(str::to_owned),
        ColumnNaming::AsWritten => {
            if scope.single_table().is_some() {
                None
            } else {
                Some(table.ref_name().to_string())
            }
        }
        ColumnNaming::JoinWriteRow => Some(table.ref_name().to_string()),
        ColumnNaming::OutputRow => None,
    };
    SqlExpr::Column {
        table: qualifier,
        name: col_name.to_string(),
    }
}

fn inject_dependent_columns(
    deps: Vec<(String, String)>,
    group_by: &mut Vec<SqlExpr>,
    grouping_sets: &mut Option<Vec<Vec<usize>>>,
    scope: &TableScope,
) {
    for (tref, col) in deps {
        let Some(table) = scope.table_by_ref(&tref) else {
            continue;
        };
        if group_key_index_for_column(group_by, table, &col, scope).is_some() {
            continue;
        }
        let idx = group_by.len();
        group_by.push(key_expr_for_column(table, &col, scope));
        if let Some(sets) = grouping_sets.as_mut() {
            for set in sets {
                set.push(idx);
            }
        }
    }
}

#[derive(Default)]
struct DepList {
    deps: Vec<(String, String)>,
    seen: HashSet<(String, String)>,
}

impl DepList {
    fn record(&mut self, table: &str, col: String) {
        let pair = (table.to_string(), col);
        if self.seen.insert(pair.clone()) {
            self.deps.push(pair);
        }
    }
}

fn collect_select_item_deps(
    item: &ast::SelectItem,
    scope: &TableScope,
    functions: &FunctionRegistry,
    pk_grouped: &HashSet<String>,
    select_aliases: &HashSet<String>,
    deps: &mut DepList,
) {
    match item {
        ast::SelectItem::UnnamedExpr(expr)
        | ast::SelectItem::ExprWithAlias { expr, .. }
        | ast::SelectItem::ExprWithAliases { expr, .. } => {
            collect_expr_deps(
                expr,
                scope,
                functions,
                pk_grouped,
                select_aliases,
                false,
                deps,
            );
        }
        ast::SelectItem::Wildcard(_) => {
            for table in scope.tables_in_order() {
                if pk_grouped.contains(table.ref_name()) {
                    record_declared_table_columns(table, deps);
                }
            }
        }
        ast::SelectItem::QualifiedWildcard(kind, _) => {
            let ast::SelectItemQualifiedWildcardKind::ObjectName(name) = kind else {
                return;
            };
            let Ok(ref_name) = normalize_object_name_checked(name) else {
                return;
            };
            if let Some(table) = scope.table_by_ref(&ref_name)
                && pk_grouped.contains(table.ref_name())
            {
                record_declared_table_columns(table, deps);
            }
        }
    }
}

fn record_declared_table_columns(table: &ResolvedTable, deps: &mut DepList) {
    let tref = table.ref_name();
    for col in &table.info.columns {
        if is_reserved_bitemporal_column(&col.name)
            || nodedb_types::columnar::schema::TS_AUDIT_COLUMNS.contains(&col.name.as_str())
        {
            continue;
        }
        deps.record(tref, col.name.clone());
    }
}

fn collect_expr_deps(
    expr: &ast::Expr,
    scope: &TableScope,
    functions: &FunctionRegistry,
    pk_grouped: &HashSet<String>,
    select_aliases: &HashSet<String>,
    skip_output_aliases: bool,
    deps: &mut DepList,
) {
    let mut collector = ColumnDepCollector {
        scope,
        functions,
        pk_grouped,
        select_aliases,
        skip_output_aliases,
        query_depth: 0,
        aggregate_depth: 0,
        deps,
    };
    let _ = Visit::visit(expr, &mut collector);
}

struct ColumnDepCollector<'a> {
    scope: &'a TableScope,
    functions: &'a FunctionRegistry,
    pk_grouped: &'a HashSet<String>,
    select_aliases: &'a HashSet<String>,
    skip_output_aliases: bool,
    query_depth: u32,
    aggregate_depth: u32,
    deps: &'a mut DepList,
}

impl ColumnDepCollector<'_> {
    fn is_grouped_barrier(&self, f: &ast::Function) -> bool {
        is_aggregate_call(f, self.functions)
            || (aggregate_call_name(f) == "grouping" && f.over.is_none())
    }
}

impl Visitor for ColumnDepCollector<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<Self::Break> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<Self::Break> {
        if self.query_depth > 0 {
            return ControlFlow::Continue(());
        }
        if let ast::Expr::Function(f) = expr
            && self.is_grouped_barrier(f)
        {
            self.aggregate_depth += 1;
            return ControlFlow::Continue(());
        }
        if self.aggregate_depth > 0 {
            return ControlFlow::Continue(());
        }
        match expr {
            ast::Expr::Identifier(ident) => {
                let col = normalize_ident(ident);
                if ident.quote_style.is_none()
                    && is_zero_arg_keyword_function(&col)
                    && !self.scope.has_declared_or_output_column(&col)
                {
                    return ControlFlow::Continue(());
                }
                if self.skip_output_aliases && self.select_aliases.contains(&col) {
                    return ControlFlow::Continue(());
                }
                if let Ok(BareColumn::Relation(table)) = self.scope.resolve_bare(&col)
                    && self.pk_grouped.contains(table.ref_name())
                {
                    self.deps.record(table.ref_name(), col);
                }
            }
            ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                let tref = normalize_ident(&parts[0]);
                let col = normalize_ident(&parts[1]);
                if let Some(table) = self.scope.table_by_ref(&tref)
                    && self.pk_grouped.contains(table.ref_name())
                    && self.scope.check_name(Some(&tref), &col).is_ok()
                {
                    self.deps.record(table.ref_name(), col);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<Self::Break> {
        if self.query_depth == 0
            && let ast::Expr::Function(f) = expr
            && self.is_grouped_barrier(f)
        {
            self.aggregate_depth = self.aggregate_depth.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
#[path = "group_pk_dep_tests.rs"]
mod tests;
