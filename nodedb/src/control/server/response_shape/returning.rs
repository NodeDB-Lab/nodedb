// SPDX-License-Identifier: BUSL-1.1

//! Shaping for DML `RETURNING` responses.
//!
//! A timeseries ingest that rejected rows reports them beside its rows, and
//! the shaper raises them as the rejected-lines notice.
//!
//! A `RETURNING` payload is a `RowsPayload`: the Data Plane's own column list
//! plus typed `Value` cells. For `RETURNING *` that column list is
//! derived from the STORED row, so a schemaless collection can carry fields no
//! catalog column declares — the list is only knowable once the rows exist.
//!
//! # The announced column list wins
//!
//! The extended query protocol answers `Describe` with a RowDescription BEFORE
//! any row exists, and pgwire sends no second RowDescription with the DataRows.
//! The two column lists are therefore decided in different places at different
//! times, and a row-derived list that disagrees with the announced one is not
//! parseable by the client at all ("DataRow field count does not match the
//! number of columns") — the statement fails outright.
//!
//! So whatever was announced is what this shaper is held to: when the caller
//! passes the statement's resolved output columns, the payload's rows are
//! projected onto exactly those columns BY NAME. A column the row does not
//! carry encodes as SQL NULL; a field the row carries that was never announced
//! is not shipped. The field count equals the announced column count *by
//! construction* rather than by coincidence, and every cell stays under the
//! name it was stored with — no padding, no truncation, no re-alignment.
//!
//! The simple-query protocol announces the same list: the planner derives a
//! DML plan's `OutputSchema` from its `RETURNING` column list, so a named
//! clause is held to those columns and their catalog types, and a returned
//! cell renders exactly as the same column renders under `SELECT`.
//!
//! `RETURNING *` announces `is_star` instead, and a star keeps the row-derived
//! list. The concrete columns of a star are only knowable once the rows exist —
//! a schemaless row carries fields no catalog column declares — which is the
//! same answer `SELECT *` gives for the same row.

use nodedb_types::{NativeCell, NdbDateTime, NodeDbError, Value};

use crate::data::executor::response_codec::ReturningRowsReply;

use crate::control::sequence::SequenceAccess;

use super::compose::kernel::{project_row, redact_rows, stamp_computed_columns};
use super::compose::star::{expanded_star_columns, row_star_columns};
use super::project::cell_keys;
use super::redaction::RedactionCtx;
use super::schema::OutputSchema;
use super::types::{DdlColType, ShapedRow, ShapedRows};

/// Shape a DML-with-`RETURNING` response.
///
/// `projection` carries the columns already announced to the client for this
/// statement, when any were. See the module docs for why they win over the
/// payload's own list. `sequences` resolves the projection's Control-Plane
/// computed columns; a projection that carries any and no access is an
/// error, never a NULL cell.
pub fn shape_returning_rows(
    payload: &[u8],
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    sequences: Option<&dyn SequenceAccess>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> Result<ShapedRows, NodeDbError> {
    let announced = announced_columns(projection);

    if payload.is_empty() {
        let empty_schema = announced.or_else(|| {
            projection.filter(|s| s.is_star && s.star.expanded && !s.columns.is_empty())
        });
        return Ok(match empty_schema {
            Some(schema) => empty_announced(schema),
            None => single_result_column_empty(),
        });
    }

    // Bytes that are not a `RowsPayload` yield no column list at all, so no
    // row shape can honour them. The statement fails, announced columns or
    // not.
    let rp = zerompk::from_msgpack::<ReturningRowsReply>(payload).map_err(|e| {
        NodeDbError::serialization(
            "msgpack",
            format!(
                "RETURNING response is not a RowsPayload ({} bytes): {e}",
                payload.len()
            ),
        )
    })?;

    let ReturningRowsReply {
        columns,
        rows,
        rejected,
    } = rp;
    // A row set has no place for a rejected row: the rows the ingest
    // rejected reach the client as the rejected-lines notice.
    if let Some(rejection) = rejected.filter(|rejection| rejection.lines > 0) {
        crate::control::server::shared::session::statement_notice::raise(
            crate::control::server::shared::sql::staging_predicates::rejected_lines_notice(
                &rejection.collection,
                rejection.lines,
            ),
        );
    }
    let mut rows = rows_keyed_by_column(&columns, rows);
    // `RETURNING` delivers stored column values to the client as a SELECT
    // does, so the same redaction applies — and it runs on the payload's own
    // names, before any projection renames or drops them.
    redact_rows(redaction.as_ref(), &mut rows);
    // Stamped after redaction and before the announced projection drops the
    // pass-through columns an expression reads.
    stamp_computed_columns(
        projection,
        &mut rows,
        sequences,
        &nodedb_crs::CrsContext::new(crs_set),
    )?;

    if let Some(schema) = projection
        && schema.is_star
        && !schema.star.spans.is_empty()
    {
        let cols = if schema.star.expanded {
            expanded_star_columns(schema, &rows)
        } else {
            row_star_columns(schema, &rows, OutputSchema::identity_column(projection))
        };
        return Ok(project_and_retype(
            &cols.lookup_keys,
            cols.display_names,
            cols.column_types,
            &rows,
        ));
    }
    let Some(schema) = announced else {
        let column_types: Vec<DdlColType> = columns
            .iter()
            .map(|col| {
                projection
                    .and_then(|s| {
                        s.columns
                            .iter()
                            .find(|c| c.lookup_key == *col || c.display_name == *col)
                    })
                    .map_or(DdlColType::Text, |c| c.ty)
            })
            .collect();
        return Ok(ShapedRows::from_rows(columns, column_types, rows));
    };
    Ok(project_onto_announced(schema, &rows))
}

/// The announced output columns, or `None` when the caller announced nothing
/// concrete (no projection, a star, or an empty column list) and the payload's
/// own list therefore stands.
fn announced_columns(projection: Option<&OutputSchema>) -> Option<&OutputSchema> {
    projection.filter(|schema| !schema.is_star && !schema.columns.is_empty())
}

/// Re-key each payload row from positional typed cells to a name-keyed row.
/// A cell keeps its `Value` form: an instant stays an instant, `Value::Null`
/// is SQL NULL, numbers and booleans are themselves. Each protocol renders
/// the cell at its own edge.
fn rows_keyed_by_column(columns: &[String], rows: Vec<Vec<NativeCell>>) -> Vec<ShapedRow> {
    rows.into_iter()
        .map(|row_vals| {
            let mut map = ShapedRow::new();
            for (col, cell) in columns.iter().zip(row_vals) {
                map.insert(col.clone(), cell.0);
            }
            map
        })
        .collect()
}

/// Project name-keyed rows onto the announced columns, in announced order.
///
/// Uses the same `project_row` + `cell_keys` pair the SELECT path uses, so a
/// `RETURNING` result and a `SELECT` result of the same columns are laid out
/// identically for the encoders.
fn project_onto_announced(schema: &OutputSchema, rows: &[ShapedRow]) -> ShapedRows {
    let lookup_keys: Vec<String> = schema
        .columns
        .iter()
        .map(|c| c.lookup_key.clone())
        .collect();
    let display_names: Vec<String> = schema
        .columns
        .iter()
        .map(|c| c.display_name.clone())
        .collect();
    let column_types: Vec<DdlColType> = schema.columns.iter().map(|c| c.ty).collect();
    project_and_retype(&lookup_keys, display_names, column_types, rows)
}

/// Project `rows` onto `(lookup_keys, display_names)` and re-read text cells
/// into their announced `column_types`.
fn project_and_retype(
    lookup_keys: &[String],
    display_names: Vec<String>,
    column_types: Vec<DdlColType>,
    rows: &[ShapedRow],
) -> ShapedRows {
    let keys = cell_keys(&display_names);

    let projected = rows
        .iter()
        .map(|row| {
            let mut out = project_row(row, lookup_keys, &display_names, &keys);
            for (key, ct) in keys.iter().zip(column_types.iter()) {
                if let Some(cell) = out.get_mut(key) {
                    retype_cell(*ct, cell);
                }
            }
            out
        })
        .collect();

    ShapedRows::from_rows(display_names, column_types, projected)
}

/// Re-read a text `RETURNING` cell as the column's announced type.
///
/// A typed cell is already a number, bool or instant and passes through. A
/// text cell under a numeric, bool or timestamp column is a stored string
/// (a schemaless row can hold `"42"` under a declared `INT`), and the
/// RowDescription this response is held to announces the catalog type — a
/// client that asked for BINARY result format is handed the scalar's wire
/// bytes, which have to come from a number, a bool or an instant, not from
/// the digits of its text form.
///
/// A cell that does not parse as its announced type is left as text. The
/// numeric and bool encoders render such text verbatim; a timestamp column
/// refuses it, because a cell under a timestamp column renders only from an
/// instant.
pub(crate) fn retype_cell(ct: DdlColType, cell: &mut Value) {
    let Value::String(text) = cell else {
        return;
    };
    let retyped = match ct {
        DdlColType::Int8 | DdlColType::Int4 | DdlColType::Int2 => {
            text.parse::<i64>().ok().map(Value::Integer)
        }
        // ISO-8601 text becomes the instant it denotes; an integer string
        // carries no unit and stays text.
        DdlColType::Timestamp => NdbDateTime::parse(text).map(Value::NaiveDateTime),
        DdlColType::Timestamptz => NdbDateTime::parse(text).map(Value::DateTime),
        // A float that parses but is not finite has no JSON form, so it stays
        // text.
        DdlColType::Float8 | DdlColType::Float4 => text
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(Value::Float),
        DdlColType::Bool => match text.as_str() {
            "t" | "true" | "TRUE" | "T" => Some(Value::Bool(true)),
            "f" | "false" | "FALSE" | "F" => Some(Value::Bool(false)),
            _ => None,
        },
        // A vector stored as text is its JSON list of numbers.
        DdlColType::Float4Array | DdlColType::Float8Array => sonic_rs::from_str::<Vec<f64>>(text)
            .ok()
            .map(|floats| Value::Array(floats.into_iter().map(Value::Float).collect())),
        // These render from text: `numeric` and `uuid` as the text itself.
        DdlColType::Text
        | DdlColType::Varchar
        | DdlColType::Bytea
        | DdlColType::Json
        | DdlColType::Jsonb
        | DdlColType::Numeric
        | DdlColType::Uuid => None,
    };
    if let Some(value) = retyped {
        *cell = value;
    }
}

/// The announced columns with no rows — a write that matched nothing still
/// answers with the result set the client was promised, only an empty one.
fn empty_announced(schema: &OutputSchema) -> ShapedRows {
    ShapedRows::from_rows(
        schema
            .columns
            .iter()
            .map(|c| c.display_name.clone())
            .collect(),
        schema.columns.iter().map(|c| c.ty).collect(),
        Vec::new(),
    )
}

/// Single "result" column with zero rows, for an empty payload with nothing
/// announced.
fn single_result_column_empty() -> ShapedRows {
    ShapedRows::from_rows(
        vec!["result".to_string()],
        ShapedRows::text_types(1),
        Vec::new(),
    )
}

#[cfg(test)]
#[path = "returning_tests.rs"]
mod tests;
