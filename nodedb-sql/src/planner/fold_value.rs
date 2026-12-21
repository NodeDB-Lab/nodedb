// SPDX-License-Identifier: Apache-2.0

//! Conversion between planner literals and the row-scope evaluator's values.
//!
//! The constant folder hands each folded operand to a `nodedb_query`
//! evaluator as a `Value` and reads the result back as a `SqlValue`. A
//! folded expression and a run-time expression then share one evaluator.

use nodedb_types::Value;

use crate::types::SqlValue;

/// `v` as the row-scope evaluator's value.
pub(crate) fn sql_to_ndb_value(v: SqlValue) -> Value {
    match v {
        SqlValue::Null => Value::Null,
        SqlValue::Bool(b) => Value::Bool(b),
        SqlValue::Int(i) => Value::Integer(i),
        SqlValue::Float(f) => Value::Float(f),
        SqlValue::Decimal(d) => Value::Decimal(d),
        SqlValue::String(s) => Value::String(s),
        SqlValue::Bytes(b) => Value::Bytes(b),
        SqlValue::Uuid(u) => Value::Uuid(u),
        SqlValue::Array(a) => Value::Array(a.into_iter().map(sql_to_ndb_value).collect()),
        SqlValue::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| (key, sql_to_ndb_value(value)))
                .collect(),
        ),
        SqlValue::Timestamp(dt) => Value::NaiveDateTime(dt),
        SqlValue::Timestamptz(dt) => Value::DateTime(dt),
        SqlValue::Geometry(g) => Value::Geometry(g),
        SqlValue::Duration(d) => Value::Duration(d),
    }
}

/// An evaluator result `v` as a planner literal.
pub(crate) fn ndb_to_sql_value(v: Value) -> SqlValue {
    match v {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Bool(b),
        Value::Integer(i) => SqlValue::Int(i),
        Value::Float(f) => SqlValue::Float(f),
        Value::String(s) => SqlValue::String(s),
        Value::Bytes(b) => SqlValue::Bytes(b),
        Value::Array(a) => SqlValue::Array(a.into_iter().map(ndb_to_sql_value).collect()),
        // TZ-aware DateTime → Timestamptz; naive → Timestamp.
        Value::DateTime(dt) => SqlValue::Timestamptz(dt),
        Value::NaiveDateTime(dt) => SqlValue::Timestamp(dt),
        Value::Uuid(u) => SqlValue::Uuid(u),
        Value::Ulid(s) | Value::Regex(s) => SqlValue::String(s),
        Value::Duration(d) => SqlValue::Duration(d),
        Value::Decimal(d) => SqlValue::Decimal(d),
        // A geometry keeps its SRID, Z and M through the fold.
        Value::Geometry(g) => SqlValue::Geometry(g),
        // Object results (ST_GeoHashDecode) reach the client as a
        // JSON-encoded string column.
        Value::Object(map) => sonic_rs::to_string(&map)
            .map(SqlValue::String)
            .unwrap_or(SqlValue::Null),
        // Structured and opaque types collapse to Null — callers that
        // need these go through the runtime expression path, not folding.
        Value::Set(_) | Value::Range { .. } | Value::Record { .. } | Value::ArrayCell(_) => {
            SqlValue::Null
        }
        // Value is #[non_exhaustive]; future variants collapse to Null in the
        // constant-folding path — runtime expression evaluation handles them.
        _ => SqlValue::Null,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::NdbDuration;

    use super::*;

    #[test]
    fn duration_round_trips_preserving_type() {
        let dur = NdbDuration::from_secs(90).expect("valid duration");
        let sql = ndb_to_sql_value(Value::Duration(dur));
        assert_eq!(sql, SqlValue::Duration(dur));
        assert_eq!(sql_to_ndb_value(sql), Value::Duration(dur));
    }
}
