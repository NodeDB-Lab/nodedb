// SPDX-License-Identifier: BUSL-1.1

//! Conversions from `nodedb_sql::types::SqlValue` into runtime / wire forms.

use nodedb_sql::types::SqlValue;

pub(crate) fn sql_value_to_nodedb_value(v: &SqlValue) -> nodedb_types::Value {
    match v {
        SqlValue::Int(i) => nodedb_types::Value::Integer(*i),
        SqlValue::Float(f) => nodedb_types::Value::Float(*f),
        SqlValue::Decimal(d) => nodedb_types::Value::Decimal(*d),
        SqlValue::String(s) => nodedb_types::Value::String(s.clone()),
        SqlValue::Bool(b) => nodedb_types::Value::Bool(*b),
        SqlValue::Null => nodedb_types::Value::Null,
        SqlValue::Array(arr) => {
            nodedb_types::Value::Array(arr.iter().map(sql_value_to_nodedb_value).collect())
        }
        SqlValue::Bytes(b) => nodedb_types::Value::Bytes(b.clone()),
        SqlValue::Uuid(u) => nodedb_types::Value::Uuid(u.clone()),
        SqlValue::Object(fields) => nodedb_types::Value::Object(
            fields
                .iter()
                .map(|(key, value)| (key.clone(), sql_value_to_nodedb_value(value)))
                .collect(),
        ),
        SqlValue::Timestamp(dt) => nodedb_types::Value::NaiveDateTime(*dt),
        SqlValue::Timestamptz(dt) => nodedb_types::Value::DateTime(*dt),
        SqlValue::Geometry(g) => nodedb_types::Value::Geometry(g.clone()),
        SqlValue::Duration(d) => nodedb_types::Value::Duration(*d),
    }
}

pub(crate) fn sql_value_to_string(v: &SqlValue) -> String {
    match v {
        SqlValue::String(s) | SqlValue::Uuid(s) => s.clone(),
        SqlValue::Int(i) => i.to_string(),
        SqlValue::Float(f) => f.to_string(),
        SqlValue::Decimal(d) => d.to_string(),
        SqlValue::Bool(b) => b.to_string(),
        SqlValue::Timestamp(dt) | SqlValue::Timestamptz(dt) => dt.to_iso8601(),
        SqlValue::Bytes(b) => format!("\\x{}", hex::encode(b)),
        SqlValue::Array(arr) => format_pg_array(arr),
        // The JSON text of the object, as a client reads it.
        SqlValue::Object(_) => {
            crate::util::wire_json::value_to_wire_json(&sql_value_to_nodedb_value(v)).to_string()
        }
        SqlValue::Null => String::new(),
        // GeoJSON text, `crs` member included for a non-WGS 84 SRID.
        SqlValue::Geometry(g) => nodedb_types::geometry::geojson_tree(g).to_string(),
        SqlValue::Duration(d) => d.to_pg_interval(),
    }
}

/// The text a document secondary index files `v` under, for an index
/// probe.
///
/// The writers of the index and this probe share one rule,
/// [`index_value_text`](crate::engine::document::store::index_value_text). A
/// value the rule names no text for matches no entry, so its own text is a
/// probe that finds nothing.
pub(crate) fn sql_value_to_index_text(v: &SqlValue) -> String {
    crate::engine::document::store::index_value_text(&sql_value_to_nodedb_value(v))
        .unwrap_or_else(|| sql_value_to_string(v))
}

fn format_pg_array(values: &[SqlValue]) -> String {
    let elements = values
        .iter()
        .map(|value| match value {
            SqlValue::Null => "NULL".to_string(),
            SqlValue::String(s) if pg_array_string_needs_quotes(s) => {
                format!("\"{}\"", s.replace('\\', "\\\\").replace('\"', "\\\""))
            }
            SqlValue::String(s) => s.clone(),
            other => sql_value_to_string(other),
        })
        .collect::<Vec<_>>();
    format!("{{{}}}", elements.join(","))
}

fn pg_array_string_needs_quotes(value: &str) -> bool {
    value.is_empty()
        || value.eq_ignore_ascii_case("null")
        || value
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, ',' | '{' | '}' | '"' | '\\'))
}

/// Raw bytes for a KV key or a single-`value` column body.
///
/// A scalar encodes through `nodedb_types::scalar_to_raw_bytes`, the same
/// rule a KV read-modify-write uses to re-encode a raw body. An array is
/// PostgreSQL array text.
pub(crate) fn sql_value_to_bytes(v: &SqlValue) -> crate::Result<Vec<u8>> {
    match v {
        SqlValue::Array(_) | SqlValue::Object(_) => Ok(sql_value_to_string(v).into_bytes()),
        SqlValue::Int(_)
        | SqlValue::Float(_)
        | SqlValue::Decimal(_)
        | SqlValue::String(_)
        | SqlValue::Bool(_)
        | SqlValue::Null
        | SqlValue::Bytes(_)
        | SqlValue::Uuid(_)
        | SqlValue::Timestamp(_)
        | SqlValue::Timestamptz(_)
        | SqlValue::Geometry(_)
        | SqlValue::Duration(_) => Ok(nodedb_types::scalar_to_raw_bytes(
            &sql_value_to_nodedb_value(v),
        )?),
    }
}

/// Encode a SQL value as plain msgpack for a field-level update literal.
///
/// Every typed scalar keeps its type: an instant is the instant ext, a UUID
/// the UUID ext, a decimal the decimal ext (a `u64` past `i64::MAX` stays a
/// `uint64`). The literal applies to the field as is, so text in their place
/// would store text in a schemaless field.
pub(crate) fn sql_value_to_msgpack(v: &SqlValue) -> crate::Result<Vec<u8>> {
    nodedb_types::value_to_typed_msgpack(&sql_value_to_nodedb_value(v)).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("update literal: {e}"),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::document::store::index_value_text;

    #[test]
    fn arrays_use_postgresql_text_syntax() {
        assert_eq!(
            sql_value_to_string(&SqlValue::Array(vec![
                SqlValue::String("public".into()),
                SqlValue::String("two words".into()),
                SqlValue::String("NULL".into()),
                SqlValue::Null,
            ])),
            "{public,\"two words\",\"NULL\",NULL}"
        );
    }

    #[test]
    fn raw_bytes_follow_the_shared_scalar_rule() {
        let cases = [
            (SqlValue::String("v1".into()), b"v1".to_vec()),
            (SqlValue::Int(7), b"7".to_vec()),
            (SqlValue::Bool(false), b"false".to_vec()),
            (SqlValue::Bytes(vec![0xff]), vec![0xff]),
            (SqlValue::Null, Vec::new()),
        ];
        for (sql, expected) in cases {
            assert_eq!(sql_value_to_bytes(&sql).unwrap(), expected, "{sql:?}");
        }
    }

    /// A literal probes the text its stored value files under, so an index
    /// lookup finds the rows the value itself equals.
    #[test]
    fn a_probe_names_the_text_the_stored_value_files_under() {
        use nodedb_types::Value;
        let decimal = |text: &str| text.parse::<rust_decimal::Decimal>().expect("decimal");
        for (literal, stored, text) in [
            (
                SqlValue::String("a@b.c".into()),
                Value::String("a@b.c".into()),
                "a@b.c",
            ),
            (SqlValue::Int(42), Value::Integer(42), "42"),
            (SqlValue::Int(2), Value::Float(2.0), "2"),
            (SqlValue::Int(2), Value::Decimal(decimal("2.00")), "2"),
            (
                SqlValue::Decimal(decimal("1.1")),
                Value::Decimal(decimal("1.10")),
                "1.1",
            ),
            (SqlValue::Decimal(decimal("2.0")), Value::Float(2.0), "2"),
            (SqlValue::Float(1.5), Value::Decimal(decimal("1.50")), "1.5"),
            (SqlValue::Bool(true), Value::Bool(true), "true"),
            (SqlValue::Bytes(vec![1, 2]), Value::Bytes(vec![1, 2]), "AQI"),
        ] {
            assert_eq!(sql_value_to_index_text(&literal), text, "{literal:?}");
            assert_eq!(
                index_value_text(&stored).as_deref(),
                Some(text),
                "{stored:?}"
            );
        }
    }
}
