// SPDX-License-Identifier: Apache-2.0

//! Materialization of declared column DEFAULTs into a parsed `VALUES` row set.

use super::value_convert::ValuesCell;
use crate::catalog::SqlCatalog;
use crate::error::Result;
use crate::planner::defaults::ColumnDefaults;
use crate::types::*;

/// Materialize declared DEFAULTs across a whole `VALUES` row set.
///
/// This is the one place a declared DEFAULT becomes a value, for every
/// engine. The plan an engine receives carries the materialized cell like a
/// supplied one, and nothing downstream reads the catalog's DEFAULT text
/// again, so one expression yields one value on every engine.
///
/// Three rules the ordering encodes:
///
/// - A column the statement supplied with an explicit value stays untouched,
///   and that includes an explicit `NULL`. `NULL` is a value the author chose;
///   overwriting it with the default would make it impossible to store one.
/// - A cell written with the `DEFAULT` keyword resolves through the column's
///   declared `DEFAULT` (or `SqlValue::Null` when no `DEFAULT` is declared).
/// - Materialized values are resolved BEFORE the caller's declared-type
///   coercion and range checks, so a default is checked like a supplied literal.
///
/// Every declaration compiles once, before the row loop, so a multi-row
/// `VALUES` clause parses each DEFAULT expression exactly once.
///
/// Returns the materialized rows and whether any materialized default was
/// volatile, so the caller can keep the plan out of the plan cache.
/// Materialized rows paired with a volatility flag indicating whether any
/// default expression was non-deterministic (so the caller skips plan caching).
pub(crate) type MaterializedRows = (Vec<Vec<(String, SqlValue)>>, bool);

pub(crate) fn materialize_defaults_in_rows(
    declared_columns: &[ColumnInfo],
    rows: Vec<Vec<(String, ValuesCell)>>,
    catalog: &dyn SqlCatalog,
) -> Result<MaterializedRows> {
    let compiled = ColumnDefaults::compile_columns(declared_columns)?;
    let mut volatile = false;
    let mut out = Vec::with_capacity(rows.len());
    for cell_row in rows {
        let (row, row_volatile) = materialize_cell_row(&compiled, cell_row, catalog)?;
        volatile |= row_volatile;
        out.push(row);
    }
    Ok((out, volatile))
}

/// Resolve one row of [`ValuesCell`]s against pre-compiled `compiled` DEFAULTs
/// and fill any omitted defaulted columns.
pub(crate) fn materialize_cell_row(
    compiled: &ColumnDefaults,
    cell_row: Vec<(String, ValuesCell)>,
    catalog: &dyn SqlCatalog,
) -> Result<(Vec<(String, SqlValue)>, bool)> {
    let mut volatile = false;
    let mut row = Vec::with_capacity(cell_row.len());
    for (name, cell) in cell_row {
        let value = match cell {
            ValuesCell::Value(v) => v,
            ValuesCell::Default => match compiled.default_for(&name) {
                Some(default) => {
                    volatile |= default.is_volatile();
                    default.evaluate_sql(catalog)?
                }
                None => SqlValue::Null,
            },
        };
        row.push((name, value));
    }
    if !compiled.is_empty() {
        volatile |= compiled.materialize_row(&mut row, catalog)?;
    }
    Ok((row, volatile))
}

/// Resolve `SET column = DEFAULT` into a `SqlExpr::Literal` using `column`'s
/// declared `DEFAULT` expression, or `SqlValue::Null` when none is declared.
///
/// Returns `(expr, volatile)`.
pub(crate) fn resolve_assignment_default(
    column: &str,
    declared_columns: &[ColumnInfo],
    catalog: &dyn SqlCatalog,
) -> Result<(SqlExpr, bool)> {
    let Some(expr_str) = declared_columns
        .iter()
        .find(|c| c.name == column)
        .and_then(|c| c.default.as_deref())
    else {
        return Ok((SqlExpr::Literal(SqlValue::Null), false));
    };
    let compiled = crate::planner::defaults::CompiledDefault::compile(column, expr_str)?;
    let volatile = compiled.is_volatile();
    let value = compiled.evaluate_sql(catalog)?;
    Ok((SqlExpr::Literal(value), volatile))
}
