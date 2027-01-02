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
        SqlValue::String(s) => s.clone(),
        SqlValue::Uuid(u) => nodedb_types::id_gen::canonical_uuid(u).unwrap_or_else(|| u.clone()),
        SqlValue::Int(i) => i.to_string(),
        SqlValue::Float(f) => nodedb_types::canonical_float_key_text(*f),
        SqlValue::Decimal(d) => nodedb_types::canonical_decimal_key_text(*d),
        SqlValue::Bool(b) => b.to_string(),
        SqlValue::Timestamp(dt) | SqlValue::Timestamptz(dt) => dt.to_iso8601(),
        SqlValue::Bytes(b) => format!("\\x{}", hex::encode(b)),
        SqlValue::Array(arr) => {
            let items: Vec<nodedb_types::Value> =
                arr.iter().map(sql_value_to_nodedb_value).collect();
            nodedb_types::pg_array_text::format_pg_array(&items)
        }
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

/// The key a document secondary index files `v` under, for an index probe.
///
/// The writers of the index and this probe share one rule,
/// [`encode_value`](crate::engine::sparse::btree_versioned::encode_index_value).
/// A value the rule names no key for matches no entry, so its own text is a
/// probe that finds nothing.
pub(crate) fn sql_value_to_index_text(v: &SqlValue) -> String {
    sql_value_to_index_text_opt(v).unwrap_or_else(|| sql_value_to_string(v))
}

/// Like [`sql_value_to_index_text`], returning `None` for non-indexable values
/// such as `NaN`.
pub(crate) fn sql_value_to_index_text_opt(v: &SqlValue) -> Option<String> {
    crate::engine::sparse::btree_versioned::encode_index_value(&sql_value_to_nodedb_value(v))
}

/// Raw bytes for a KV key.
///
/// Equal numeric values share one canonical byte key (`1`, `1.0`, `1.00`,
/// `-0.0`, `-0.00`), matching [`sql_value_to_string`] and
/// [`nodedb_types::value_to_pk_string`]. Every other value uses
/// [`sql_value_to_bytes`].
pub(crate) fn sql_value_to_key_bytes(v: &SqlValue) -> crate::Result<Vec<u8>> {
    match v {
        SqlValue::Float(f) => Ok(nodedb_types::canonical_float_key_text(*f).into_bytes()),
        SqlValue::Decimal(d) => Ok(nodedb_types::canonical_decimal_key_text(*d).into_bytes()),
        SqlValue::Uuid(u) => Ok(nodedb_types::id_gen::canonical_uuid(u)
            .unwrap_or_else(|| u.clone())
            .into_bytes()),
        _ => sql_value_to_bytes(v),
    }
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
    use crate::engine::sparse::btree_versioned::encode_index_value;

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
        let ts = nodedb_types::NdbDateTime::parse("2024-01-01T00:00:00Z").unwrap();
        assert_eq!(
            sql_value_to_string(&SqlValue::Array(vec![
                SqlValue::Timestamp(ts),
                SqlValue::Timestamptz(ts),
            ])),
            r#"{"2024-01-01 00:00:00","2024-01-01 00:00:00+00"}"#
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

    #[test]
    fn equal_numeric_keys_share_one_text_and_kv_key_bytes() {
        let dec = |s: &str| SqlValue::Decimal(s.parse().expect("decimal"));
        for (values, expected) in [
            (
                vec![
                    SqlValue::Int(1),
                    SqlValue::Float(1.0),
                    dec("1"),
                    dec("1.00"),
                ],
                "1",
            ),
            (
                vec![
                    SqlValue::Int(0),
                    SqlValue::Float(-0.0),
                    dec("0.00"),
                    dec("-0.00"),
                ],
                "0",
            ),
            (vec![SqlValue::Float(1.5), dec("1.50")], "1.5"),
        ] {
            for value in values {
                assert_eq!(sql_value_to_string(&value), expected, "{value:?}");
                assert_eq!(
                    sql_value_to_key_bytes(&value).unwrap(),
                    expected.as_bytes(),
                    "{value:?}"
                );
            }
        }
        // Raw single-value column bodies keep their declared decimal scale.
        assert_eq!(sql_value_to_bytes(&dec("1.00")).unwrap(), b"1.00");

        let upper_uuid = SqlValue::Uuid("550E8400-E29B-41D4-A716-446655440000".into());
        let compact_uuid = SqlValue::Uuid("550e8400e29b41d4a716446655440000".into());
        let canonical_uuid = "550e8400-e29b-41d4-a716-446655440000";
        for u in [upper_uuid, compact_uuid] {
            assert_eq!(sql_value_to_string(&u), canonical_uuid);
            assert_eq!(
                sql_value_to_key_bytes(&u).unwrap(),
                canonical_uuid.as_bytes()
            );
        }
    }

    /// A literal probes the key its stored value files under, so an index
    /// lookup finds the rows the value itself equals.
    #[test]
    fn a_probe_names_the_key_the_stored_value_files_under() {
        use nodedb_types::Value;
        let decimal = |text: &str| text.parse::<rust_decimal::Decimal>().expect("decimal");
        for (literal, stored) in [
            (
                SqlValue::String("a@b.c".into()),
                Value::String("a@b.c".into()),
            ),
            (SqlValue::Int(42), Value::Integer(42)),
            (SqlValue::Int(2), Value::Float(2.0)),
            (SqlValue::Int(2), Value::Decimal(decimal("2.00"))),
            (
                SqlValue::Decimal(decimal("1.1")),
                Value::Decimal(decimal("1.10")),
            ),
            (SqlValue::Decimal(decimal("2.0")), Value::Float(2.0)),
            (SqlValue::Float(1.5), Value::Decimal(decimal("1.50"))),
            (SqlValue::Bool(true), Value::Bool(true)),
            (SqlValue::Bytes(vec![1, 2]), Value::Bytes(vec![1, 2])),
        ] {
            let probe = sql_value_to_index_text_opt(&literal);
            assert!(probe.is_some(), "{literal:?}");
            assert_eq!(probe, encode_index_value(&stored), "{literal:?}");
        }
    }
}
