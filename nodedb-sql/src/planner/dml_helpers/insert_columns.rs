// SPDX-License-Identifier: Apache-2.0

//! Column resolution and row-shape checks for `VALUES`-clause inserts.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::types::*;

/// Resolve the effective column list for a `VALUES`-clause INSERT/UPSERT.
///
/// A *positional* insert — `INSERT INTO t VALUES (...)` with no explicit
/// column list — must still bind each value to the collection's declared
/// column names. Left alone, `convert_value_rows` falls back to synthetic
/// `col0`, `col1`, ... names for every value (see its `col{i}` fallback
/// below): the row stores fine, but named projections and WHERE predicates
/// can never find it again.
///
/// Named inserts (`columns` already non-empty) and schemaless collections
/// (`info.columns` empty — there is no declared order to bind to) pass
/// through unchanged; the `col{i}` fallback remains the last resort for
/// those.
///
/// Fewer values than declared columns binds by position against the
/// leading columns, consistent with a partial named insert (e.g.
/// `INSERT INTO t (id) VALUES (1)` on a wider table also only binds
/// `id`). More values than declared columns is rejected outright:
/// inventing a `colN` slot for the overflow would reproduce the exact
/// unaddressable-column failure this fix closes.
pub(crate) fn resolve_insert_columns(
    columns: Vec<String>,
    info: &CollectionInfo,
    rows: &[ast::Parens<Vec<ast::Expr>>],
) -> Result<Vec<String>> {
    if !columns.is_empty() || info.columns.is_empty() {
        return Ok(columns);
    }

    let declared: Vec<String> = info.columns.iter().map(|c| c.name.clone()).collect();
    if let Some(row) = rows.iter().find(|row| row.len() > declared.len()) {
        return Err(SqlError::InsertColumnArityMismatch {
            collection: info.name.clone(),
            given: row.len(),
            declared: declared.len(),
        });
    }
    Ok(declared)
}

/// Refuse a `VALUES` row whose value count differs from the named column list.
///
/// A row with extra values would drop them, and a row with fewer would leave a
/// named column unbound. Every engine binds a row by position against the
/// column list, so the check runs once, before the engine split. A positional
/// insert (`columns` empty) has no list to compare against.
pub(crate) fn refuse_row_arity_mismatch(
    table_name: &str,
    columns: &[String],
    rows: &[ast::Parens<Vec<ast::Expr>>],
) -> Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    match rows
        .iter()
        .enumerate()
        .find(|(_, row)| row.len() != columns.len())
    {
        Some((index, row)) => Err(SqlError::Arity {
            detail: format!(
                "INSERT/UPSERT into '{table_name}': row {} has {} value(s) but the column list names {}. \
                 List one value for each named column.",
                index + 1,
                row.len(),
                columns.len()
            ),
        }),
        None => Ok(()),
    }
}
