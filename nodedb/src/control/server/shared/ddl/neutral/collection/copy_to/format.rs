// SPDX-License-Identifier: BUSL-1.1

//! Format serializers for COPY TO: NDJSON, JSON array, CSV.
//!
//! Every format writes the result set's columns in their SELECT order. A
//! cell the row lacks writes as null, as a SELECT reads it as NULL.

use nodedb_sql::ddl_ast::statement::CopyFormat;
use sonic_rs;

use crate::control::server::response_shape::cell::value_to_wire_json;
use crate::control::server::response_shape::types::{ShapedRow, ShapedRows};
use crate::control::server::shared::ddl::result::DdlError;

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Serialize a shaped result set to bytes in the requested format.
pub(super) fn serialize_rows(
    rows: &ShapedRows,
    format: &CopyFormat,
    delimiter: char,
    header: bool,
) -> Result<Vec<u8>, DdlError> {
    match format {
        CopyFormat::Ndjson => serialize_ndjson(rows),
        CopyFormat::JsonArray => serialize_json_array(rows),
        CopyFormat::Csv => serialize_csv(rows, delimiter, header),
        // The parser refuses a GeoTIFF export, so no plan names one.
        CopyFormat::GeoTiff => Err(ddl_err(
            "0A000",
            "COPY TO does not write GeoTIFF; export with FORMAT ndjson, json, or csv",
        )),
    }
}

/// One row as a JSON object text, its keys in column order.
///
/// The keys are the result set's cell keys: a repeated column name takes a
/// `_<n>` suffix, so no key repeats in the object.
fn row_object_text(keys: &[String], row: &ShapedRow) -> Result<String, DdlError> {
    let mut out = String::from("{");
    for (index, key) in keys.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let cell = row
            .get(key)
            .map_or(serde_json::Value::Null, value_to_wire_json);
        let key_text = sonic_rs::to_string(key)
            .map_err(|e| DdlError::internal(format!("COPY TO: JSON serialization error: {e}")))?;
        let cell_text = sonic_rs::to_string(&cell)
            .map_err(|e| DdlError::internal(format!("COPY TO: JSON serialization error: {e}")))?;
        out.push_str(&key_text);
        out.push(':');
        out.push_str(&cell_text);
    }
    out.push('}');
    Ok(out)
}

fn serialize_ndjson(rows: &ShapedRows) -> Result<Vec<u8>, DdlError> {
    let keys = rows.cell_keys();
    let mut out = Vec::with_capacity(rows.rows.len() * 64);
    for row in &rows.rows {
        out.extend_from_slice(row_object_text(&keys, row)?.as_bytes());
        out.push(b'\n');
    }
    Ok(out)
}

fn serialize_json_array(rows: &ShapedRows) -> Result<Vec<u8>, DdlError> {
    let keys = rows.cell_keys();
    let mut out = Vec::with_capacity(rows.rows.len() * 64 + 2);
    out.push(b'[');
    for (index, row) in rows.rows.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(row_object_text(&keys, row)?.as_bytes());
    }
    out.push(b']');
    Ok(out)
}

fn serialize_csv(rows: &ShapedRows, delimiter: char, header: bool) -> Result<Vec<u8>, DdlError> {
    let keys = rows.cell_keys();
    let mut out = Vec::with_capacity(rows.rows.len() * keys.len() * 16);

    // The header names the columns as the SELECT announces them.
    if header && !rows.columns.is_empty() {
        let names: Vec<&str> = rows.columns.iter().map(String::as_str).collect();
        out.extend_from_slice(csv_row(&names, delimiter).as_bytes());
        out.push(b'\n');
    }

    for row in &rows.rows {
        let values: Vec<String> = keys
            .iter()
            .map(|key| {
                row.get(key).map_or(Ok(String::new()), |cell| {
                    json_value_to_csv_field(&value_to_wire_json(cell))
                })
            })
            .collect::<Result<_, _>>()?;
        let fields: Vec<&str> = values.iter().map(String::as_str).collect();
        out.extend_from_slice(csv_row(&fields, delimiter).as_bytes());
        out.push(b'\n');
    }

    Ok(out)
}

/// Format one CSV row with RFC 4180 quoting.
fn csv_row(fields: &[&str], delimiter: char) -> String {
    let parts: Vec<String> = fields.iter().map(|f| csv_quote(f, delimiter)).collect();
    parts.join(&delimiter.to_string())
}

/// RFC 4180 CSV field quoting: quote if field contains delimiter, `"`, `\r`, or `\n`.
fn csv_quote(s: &str, delimiter: char) -> String {
    if s.contains(delimiter) || s.contains('"') || s.contains('\r') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// Convert a JSON value to a CSV field string (without quoting — handled by csv_quote).
fn json_value_to_csv_field(val: &serde_json::Value) -> Result<String, DdlError> {
    Ok(match val {
        serde_json::Value::Null => String::new(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => sonic_rs::to_string(val)
            .map_err(|e| {
                DdlError::internal(format!("COPY TO CSV: JSON serialization error: {e}"))
            })?,
    })
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;

    use super::*;
    use crate::control::server::response_shape::types::DdlColType;

    /// Columns `b, a` with `a` missing in the second row.
    fn shaped() -> ShapedRows {
        let mut first = ShapedRow::new();
        first.insert("b".to_string(), Value::Integer(1));
        first.insert("a".to_string(), Value::String("x".to_string()));
        let mut second = ShapedRow::new();
        second.insert("b".to_string(), Value::Integer(2));
        ShapedRows::from_rows(
            vec!["b".to_string(), "a".to_string()],
            vec![DdlColType::Int8, DdlColType::Text],
            vec![first, second],
        )
    }

    #[test]
    fn ndjson_keeps_column_order_and_writes_missing_cells_as_null() {
        let bytes = serialize_rows(&shaped(), &CopyFormat::Ndjson, ',', false).expect("ndjson");
        assert_eq!(
            String::from_utf8(bytes).expect("utf8"),
            "{\"b\":1,\"a\":\"x\"}\n{\"b\":2,\"a\":null}\n"
        );
    }

    #[test]
    fn json_array_keeps_column_order() {
        let bytes = serialize_rows(&shaped(), &CopyFormat::JsonArray, ',', false).expect("json");
        assert_eq!(
            String::from_utf8(bytes).expect("utf8"),
            "[{\"b\":1,\"a\":\"x\"},{\"b\":2,\"a\":null}]"
        );
    }

    #[test]
    fn csv_header_and_fields_follow_column_order() {
        let bytes = serialize_rows(&shaped(), &CopyFormat::Csv, ',', true).expect("csv");
        assert_eq!(String::from_utf8(bytes).expect("utf8"), "b,a\n1,x\n2,\n");
    }

    #[test]
    fn csv_header_names_the_columns_of_an_empty_result() {
        let empty = ShapedRows::from_rows(
            vec!["b".to_string(), "a".to_string()],
            vec![DdlColType::Int8, DdlColType::Text],
            Vec::new(),
        );
        let bytes = serialize_rows(&empty, &CopyFormat::Csv, ',', true).expect("csv");
        assert_eq!(String::from_utf8(bytes).expect("utf8"), "b,a\n");
    }
}
