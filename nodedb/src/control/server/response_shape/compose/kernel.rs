// SPDX-License-Identifier: BUSL-1.1

//! Pure shaping kernel over an already-decoded Data-Plane value.
//!
//! [`shape_decoded_rows`] unwraps the `{id, data}` scan envelope, redacts,
//! and either projects the SELECT list or derives the column union. It is
//! the shared core both the materialized path and every per-batch lazy
//! streaming caller (pgwire, native, http) call directly.

use std::collections::HashSet;

use nodedb_types::Value;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;

use crate::control::sequence::SequenceAccess;
use crate::data::executor::response_codec::RowContext;

use super::super::project::{push_flat_rows, push_row_bodies};
use super::super::redaction::RedactionCtx;
use super::super::schema::OutputSchema;
use super::super::stamp::{NoSequenceAccess, stamp_rows};
use super::super::types::{DdlColType, ShapedRow, ShapedRows};

/// Pure shaping core: given an already-decoded Data-Plane value, unwrap the
/// `{id, data}` scan envelope via `push_flat_rows`, then either select the
/// named SELECT-list columns when a projection is given. A star over closed
/// relations returns their storage order. Any other star derives the
/// identity-first column union across all rows.
///
/// Callers needing the composed materialized-shaping order (KV wrap, vector
/// translation, payload decode) use `shape_response_materialized`; this
/// function does none of that. A streamed scan batch has no plan to KV-wrap
/// or vector-translate but still needs the same envelope-unwrap + projection
/// logic applied per batch, so streaming callers call this directly.
///
/// `context` is the row shape of the payload's producer: only
/// [`RowContext::ScanEnvelope`] rows are unwrapped.
///
/// `sequences` resolves the sequence accessors of the projection's
/// Control-Plane computed columns (`cp_computed`). An accessor call with
/// `None` is an error: the alias would otherwise project as NULL.
pub fn shape_decoded_rows(
    decoded: Value,
    context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> crate::Result<ShapedRows> {
    let mut rows = Vec::new();
    if projection.is_some_and(|s| !s.is_star) {
        push_row_bodies(decoded, context, &mut rows);
    } else {
        push_flat_rows(
            decoded,
            context,
            OutputSchema::identity_column(projection),
            &mut rows,
        )?;
    }

    // Column-level redaction runs on the flat row maps, AFTER the scan
    // envelope is unwrapped and BEFORE any projection or column derivation.
    //
    // After projection, `SELECT email AS contact` would have renamed the
    // field out from under its rule; after column derivation, a
    // `RedactionMode::Null` column would be missing from a `SELECT *` result
    // instead of present and null. Both orderings deliver data the policy
    // says to withhold, so the hook belongs exactly here.
    redact_rows(redaction.as_ref(), &mut rows);

    // Control-Plane computed columns are stamped onto the flat rows AFTER
    // redaction (an expression reads the values the policy lets through)
    // and BEFORE projection (the projection drops the pass-through base
    // columns the expression reads and keeps only the alias).
    stamp_computed_columns(
        projection,
        &mut rows,
        sequences,
        &nodedb_crs::CrsContext::new(crs_set),
    )?;

    match projection {
        Some(s) if !s.is_star && !s.columns.is_empty() => {
            let lookup_keys: Vec<String> = s.columns.iter().map(|c| c.lookup_key.clone()).collect();
            let display_names: Vec<String> =
                s.columns.iter().map(|c| c.display_name.clone()).collect();
            let column_types: Vec<DdlColType> = s.columns.iter().map(|c| c.ty).collect();
            project_typed_rows(&rows, &lookup_keys, display_names, column_types)
        }
        // A star over closed relations returns their storage order and declared
        // column types. A star over an open relation reads its columns from the
        // rows, keeping declared types for declared columns and `Text` for
        // undeclared fields. Both keep each named entry in its SELECT-list
        // place.
        Some(s) if s.is_star && !s.star.spans.is_empty() => {
            let cols = if s.star.expanded {
                super::star::expanded_star_columns(s, &rows)
            } else {
                super::star::row_star_columns(s, &rows, OutputSchema::identity_column(projection))
            };
            project_typed_rows(
                &rows,
                &cols.lookup_keys,
                cols.display_names,
                cols.column_types,
            )
        }
        _ => {
            // Star / derived columns come from rows with no catalog type, so
            // they stay TEXT — typing them would regress `SELECT *` on
            // schemaless collections.
            let mut columns = derive_columns(&rows, OutputSchema::identity_column(projection));
            if let Some(s) = projection {
                columns.retain(|c| !s.star.computed_keys.contains(c));
            }
            let column_types = ShapedRows::text_types(columns.len());
            Ok(ShapedRows::from_rows(columns, column_types, rows))
        }
    }
}

/// Project `rows` onto `(lookup_keys, display_names)` while preserving
/// `column_types` and validating declared integer widths.
fn project_typed_rows(
    rows: &[ShapedRow],
    lookup_keys: &[String],
    display_names: Vec<String>,
    column_types: Vec<DdlColType>,
) -> crate::Result<ShapedRows> {
    // Row cells are stored under per-column unique keys, not display names:
    // duplicate display names (`SELECT w.id, b.id` → `id`, `id`) would collide
    // in the row map and collapse both wire columns to the last value.
    // Encoders re-derive the same keys via `cell_keys` when reading cells.
    let keys = super::super::project::cell_keys(&display_names);
    let mut projected_rows: Vec<ShapedRow> = rows
        .iter()
        .map(|row| project_row(row, lookup_keys, &display_names, &keys))
        .collect();
    // An integer cell is checked at the width its column announces:
    // a `SUM` over `integer` past `i64` is "bigint out of range".
    super::super::int_fit::fit_integer_cells(&keys, &column_types, &mut projected_rows)?;
    Ok(ShapedRows::from_rows(
        display_names,
        column_types,
        projected_rows,
    ))
}

/// Stamp the projection's Control-Plane computed columns onto the flat rows.
///
/// A projection with no computed column is a no-op whatever `sequences` is.
/// A caller with no session sequence state (a per-batch stream, gateway
/// forwarding, a clone merge) passes `None`. A column that calls no sequence
/// accessor evaluates there all the same. A sequence accessor call is
/// refused, never shipped as NULL under the alias.
pub(in crate::control::server::response_shape) fn stamp_computed_columns(
    projection: Option<&OutputSchema>,
    rows: &mut [ShapedRow],
    sequences: Option<&dyn SequenceAccess>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let Some(schema) = projection.filter(|s| !s.cp_computed.is_empty()) else {
        return Ok(());
    };
    let access: &dyn SequenceAccess = match sequences {
        Some(access) => access,
        None => &NoSequenceAccess,
    };
    stamp_rows(rows, &schema.cp_computed, access, crs)
}

/// Apply the statement's column-level redaction policy to every flat row.
///
/// A `None` context means the producer has no requester identity in scope and
/// therefore no roles to evaluate a policy against.
pub(in crate::control::server::response_shape) fn redact_rows(
    redaction: Option<&RedactionCtx<'_>>,
    rows: &mut [ShapedRow],
) {
    let Some(ctx) = redaction else {
        return;
    };
    for row in rows.iter_mut() {
        ctx.mask_row(row);
    }
}

/// Select and rename one flat row's fields per the projection lists, trying
/// each candidate key in order: the full lookup key, then the bare
/// (post-dot) column name, then the SELECT alias.
///
/// Cells are inserted under `cell_keys` (unique per column, see
/// [`super::super::project::cell_keys`]) rather than the display names, which
/// may repeat across columns and would otherwise collapse in the output map.
pub(in crate::control::server::response_shape) fn project_row(
    row: &ShapedRow,
    lookup_keys: &[String],
    display_names: &[String],
    cell_keys: &[String],
) -> ShapedRow {
    let mut out = ShapedRow::new();
    for (i, lookup_key) in lookup_keys.iter().enumerate() {
        let bare = lookup_key
            .rfind('.')
            .map(|dot_pos| &lookup_key[dot_pos + 1..])
            .unwrap_or(lookup_key.as_str());
        let display_name = display_names
            .get(i)
            .map(String::as_str)
            .unwrap_or(lookup_key.as_str());
        let value = row
            .get(lookup_key.as_str())
            .or_else(|| {
                if bare != lookup_key {
                    row.get(bare)
                } else {
                    None
                }
            })
            .or_else(|| {
                if display_name != lookup_key.as_str() && display_name != bare {
                    row.get(display_name)
                } else {
                    None
                }
            })
            .cloned()
            .unwrap_or(Value::Null);
        let cell_key = cell_keys.get(i).map(String::as_str).unwrap_or(display_name);
        out.insert(cell_key.to_string(), value);
    }
    out
}

/// Derive the identity-first column union across all rows: `identity` first
/// when the first row has it, then each row's remaining keys in first-seen
/// order.
///
/// This is the order of a star over a schemaless relation. A schemaless
/// document body is a map, so it keeps no field order. The write order of
/// the fields is not stored. Within one row the keys come in byte order,
/// the order a `ShapedRow` iterates in.
/// That order is the same on every run, every node and every protocol.
///
/// Membership lives in a set beside the vec. Rescanning the vec instead
/// makes the union quadratic in the number of distinct columns.
pub(super) fn derive_columns(rows: &[ShapedRow], identity: &str) -> Vec<String> {
    let mut cols: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    if let Some(first) = rows.first() {
        if first.contains_key(identity) {
            cols.push(identity.to_string());
            seen.insert(identity);
        }
        for key in first.keys() {
            if key != identity && !is_hidden_row_key(key) {
                cols.push(key.clone());
                seen.insert(key.as_str());
            }
        }
    }
    for row in rows.iter().skip(1) {
        for key in row.keys() {
            if !is_hidden_row_key(key) && seen.insert(key.as_str()) {
                cols.push(key.clone());
            }
        }
    }
    cols
}

/// Whether a star leaves out the row key `key`.
///
/// The strict `__*_ms` slots stay hidden. So does every working key a plan
/// adds for its own use, such as the row number `DISTINCT ON` filters on.
/// Every tail keeps a working key, so rows leave the query with it and the
/// star drops it here.
pub(super) fn is_hidden_row_key(key: &str) -> bool {
    key == "_surrogate"
        || is_reserved_bitemporal_column(key)
        || nodedb_query::working_field::is_working_field(key)
}

/// A result set with no columns and no rows.
pub(in crate::control::server::response_shape) fn empty_shaped() -> ShapedRows {
    ShapedRows::from_rows(Vec::new(), Vec::new(), Vec::new())
}

/// A single `result` text column holding one row of `text`.
pub(in crate::control::server::response_shape) fn single_result_row(text: String) -> ShapedRows {
    let mut row = ShapedRow::new();
    row.insert("result".to_string(), Value::String(text));
    ShapedRows::from_rows(
        vec!["result".to_string()],
        ShapedRows::text_types(1),
        vec![row],
    )
}

#[cfg(test)]
#[path = "kernel_tests.rs"]
mod tests;
