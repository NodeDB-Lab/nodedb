// SPDX-License-Identifier: BUSL-1.1

//! The one converter pair between `rmpv::Value` and `nodedb_types::Value`.
//!
//! Timeseries rows, trigger batches and `RETURNING` projections all move
//! between the two dynamic forms. Both directions live here so an instant,
//! a binary blob or a nested map renders the same way on every path.
//!
//! Instants cross as the msgpack ext `nodedb_types::write_instant` produces:
//! `rmpv::Value::Ext(1 | 2, <i64 BE micros>)`. A geometry crosses as the
//! geometry ext: `rmpv::Value::Ext(3, <SridGeometry msgpack>)`. A UUID and a
//! decimal read from their exts (types 4 and 5), and a decimal crosses as the
//! decimal ext. Every other ext type reads as `Value::Null`, the rule
//! `nodedb_types::value_from_msgpack` applies.

use std::collections::HashMap;

use nodedb_types::json_msgpack::{EXT_GEOMETRY, geometry_from_ext, instant_from_ext};
use nodedb_types::{InstantKind, Value};

/// Convert an `rmpv::Value` to a `nodedb_types::Value`.
///
/// - `Integer` outside `i64` reads as its `u64` bits cast to `i64`.
/// - A `String` that is not UTF-8 reads as `Value::Bytes` of its raw bytes.
/// - A map key that is not a string renders through rmpv's `Display`.
/// - `Ext` reads as an instant for ext types 1 and 2, a geometry for ext
///   type 3, a UUID for ext type 4, a decimal for ext type 5, else
///   `Value::Null`.
pub fn rmpv_to_value(v: &rmpv::Value) -> Value {
    match v {
        rmpv::Value::Nil => Value::Null,
        rmpv::Value::Boolean(b) => Value::Bool(*b),
        rmpv::Value::Integer(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => Value::Integer(i),
            (None, Some(u)) => Value::Integer(u as i64),
            (None, None) => Value::Null,
        },
        rmpv::Value::F32(f) => Value::Float(f64::from(*f)),
        rmpv::Value::F64(f) => Value::Float(*f),
        rmpv::Value::String(s) => match s.as_str() {
            Some(text) => Value::String(text.to_string()),
            None => Value::Bytes(s.as_bytes().to_vec()),
        },
        rmpv::Value::Binary(b) => Value::Bytes(b.clone()),
        rmpv::Value::Array(items) => Value::Array(items.iter().map(rmpv_to_value).collect()),
        rmpv::Value::Map(entries) => {
            let mut map = HashMap::with_capacity(entries.len());
            for (key, value) in entries {
                let name = match key {
                    rmpv::Value::String(s) => match s.as_str() {
                        Some(text) => text.to_string(),
                        None => key.to_string(),
                    },
                    other => other.to_string(),
                };
                map.insert(name, rmpv_to_value(value));
            }
            Value::Object(map)
        }
        rmpv::Value::Ext(ext_type, payload) => match instant_from_ext(*ext_type, payload) {
            Some((kind, micros)) => kind.from_micros(micros),
            None => match geometry_from_ext(*ext_type, payload) {
                Some(geometry) => Value::Geometry(geometry),
                None => nodedb_types::json_msgpack::scalar_from_ext(*ext_type, payload)
                    .unwrap_or(Value::Null),
            },
        },
    }
}

/// Convert a `nodedb_types::Value` to an `rmpv::Value`.
///
/// Mirrors `nodedb_types::value_to_msgpack` variant for variant, so an rmpv
/// row encodes to the same bytes a `Value` row does:
///
/// - `Uuid`, `Ulid`, `Regex` and `Duration` are strings.
/// - `Decimal` is the decimal ext, except one above `i64::MAX` that fits
///   `u64`, which is that integer.
/// - `Geometry` is the geometry ext.
/// - `Set` is an array. `Vector` is an array of `F64`.
/// - `ArrayCell` is a `{coords, attrs}` map, plus `_ts_system` when versioned.
/// - `Range` and `Record` have no rmpv form and become `Nil`.
pub fn value_to_rmpv(v: &Value) -> rmpv::Value {
    match v {
        Value::Null => rmpv::Value::Nil,
        Value::Bool(b) => rmpv::Value::Boolean(*b),
        Value::Integer(n) => rmpv::Value::Integer((*n).into()),
        Value::Float(f) => rmpv::Value::F64(*f),
        Value::String(s) | Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => {
            rmpv::Value::String(s.as_str().into())
        }
        Value::Bytes(b) => rmpv::Value::Binary(b.clone()),
        Value::Array(items) | Value::Set(items) => {
            rmpv::Value::Array(items.iter().map(value_to_rmpv).collect())
        }
        Value::Object(map) => rmpv::Value::Map(
            map.iter()
                .map(|(k, v)| (rmpv::Value::String(k.as_str().into()), value_to_rmpv(v)))
                .collect(),
        ),
        Value::DateTime(dt) => instant_ext(InstantKind::Utc, dt.micros),
        Value::NaiveDateTime(dt) => instant_ext(InstantKind::Naive, dt.micros),
        Value::Duration(d) => rmpv::Value::String(d.to_pg_interval().into()),
        Value::Decimal(d) => match Value::decimal_as_wide_u64(d) {
            Some(u) => rmpv::Value::Integer(u.into()),
            None => rmpv::Value::Ext(
                nodedb_types::json_msgpack::EXT_DECIMAL,
                d.serialize().to_vec(),
            ),
        },
        Value::Geometry(g) => match zerompk::to_msgpack_vec(g) {
            Ok(payload) => rmpv::Value::Ext(EXT_GEOMETRY, payload),
            Err(_) => rmpv::Value::Nil,
        },
        Value::Range { .. } | Value::Record { .. } => rmpv::Value::Nil,
        Value::Vector(floats) => rmpv::Value::Array(
            floats
                .iter()
                .map(|f| rmpv::Value::F64(f64::from(*f)))
                .collect(),
        ),
        Value::ArrayCell(cell) => {
            let mut fields = vec![
                (
                    rmpv::Value::String("coords".into()),
                    rmpv::Value::Array(cell.coords.iter().map(value_to_rmpv).collect()),
                ),
                (
                    rmpv::Value::String("attrs".into()),
                    rmpv::Value::Array(cell.attrs.iter().map(value_to_rmpv).collect()),
                ),
            ];
            if let Some(ts) = cell.system_time {
                fields.push((
                    rmpv::Value::String("_ts_system".into()),
                    rmpv::Value::Integer(ts.into()),
                ));
            }
            rmpv::Value::Map(fields)
        }
        // `Value` is `#[non_exhaustive]`: a variant this crate cannot name
        // has no rmpv form.
        _ => rmpv::Value::Nil,
    }
}

fn instant_ext(kind: InstantKind, micros: i64) -> rmpv::Value {
    rmpv::Value::Ext(kind.ext_type(), micros.to_be_bytes().to_vec())
}

#[cfg(test)]
#[path = "rmpv_value_tests.rs"]
mod tests;
