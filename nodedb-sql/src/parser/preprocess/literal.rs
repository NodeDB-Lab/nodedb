// SPDX-License-Identifier: Apache-2.0

//! SQL literal canonicalization for `nodedb_types::Value`.

use nodedb_types::Value;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::sql_quote::quote_literal;

use crate::error::{Result, SqlError};

/// Convert a `nodedb_types::Value` to a SQL literal string.
///
/// Used by pre-processing and by Origin's pgwire handlers to build SQL
/// from parsed field maps.
///
/// A UUID, an instant and bytes render as the typed literal a bound
/// parameter of that type resolves through (`UUID '...'`, `TIMESTAMPTZ
/// '...'`, `TIMESTAMP '...'`, `BYTEA '\x...'`), so the row stores the typed
/// value, never its text. A decimal renders as its digits, or `NUMERIC
/// '5'` when it has no fractional part. A float carries an exponent
/// (`2e0`), and a non-finite float is `'NaN'::FLOAT8`, `'Infinity'::FLOAT8`
/// or `'-Infinity'::FLOAT8`, so it reads back as a float. An object renders
/// as the typed object call `jsonb_build_object('k', v, ...)` of its fields
/// in key order. A geometry renders as `ST_GeomFromWKB(X'...')` of its
/// EWKB, which holds the SRID, Z, M and the exact coordinates. A vector
/// renders as the `ARRAY[...]` of its floats. A ULID and a UUID whose text
/// is no UUID render as quoted text.
///
/// # Errors
///
/// [`SqlError::FeatureNotSupported`] for a set, a regex, a range, a record
/// and an array cell: no SQL literal reads back as them.
/// [`SqlError::DataException`] for a geometry past the WKB size limits.
pub fn value_to_sql_literal(value: &Value) -> Result<String> {
    if let Some(literal) = crate::params::ParamValue::typed_from_value(value)
        .as_ref()
        .and_then(crate::params_typed::typed_param_sql_literal)
    {
        return Ok(literal);
    }
    Ok(match value {
        Value::String(s) => quote_literal(s),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => crate::params_typed::float_literal_text(*f),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Array(items) => {
            let inner = items
                .iter()
                .map(value_to_sql_literal)
                .collect::<Result<Vec<_>>>()?;
            format!("ARRAY[{}]", inner.join(", "))
        }
        Value::Bytes(b) => quote_literal(&format!("\\x{}", hex::encode(b))),
        Value::Object(map) => {
            // The typed object call, so every field keeps its exact type.
            let mut fields: Vec<_> = map.iter().collect();
            fields.sort_by(|a, b| a.0.cmp(b.0));
            let args = fields
                .into_iter()
                .map(|(key, value)| -> Result<String> {
                    Ok(format!(
                        "{}, {}",
                        quote_literal(key),
                        value_to_sql_literal(value)?
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            format!(
                "{}({})",
                crate::planner::dml_helpers::OBJECT_FUNCTION,
                args.join(", ")
            )
        }
        // A UUID whose text is no UUID: its text.
        Value::Uuid(u) | Value::Ulid(u) => quote_literal(u),
        Value::DateTime(dt) | Value::NaiveDateTime(dt) => quote_literal(&dt.to_string()),
        Value::Duration(d) => quote_literal(&d.to_string()),
        Value::Decimal(d) => crate::params_typed::decimal_literal_text(d),
        Value::Geometry(g) => geometry_literal(g)?,
        Value::Vector(floats) => {
            let inner: Vec<String> = floats
                .iter()
                .map(|f| crate::params_typed::float_literal_text(f64::from(*f)))
                .collect();
            format!("ARRAY[{}]", inner.join(", "))
        }
        // A set, a regex, a range, a record and an array cell. `Value` is
        // non-exhaustive, so a kind with no arm above is refused here too.
        other => {
            return Err(SqlError::FeatureNotSupported {
                detail: format!("a {} value has no SQL literal", other.type_name()),
            });
        }
    })
}

/// `ST_GeomFromWKB(X'...')` over the EWKB of `geometry`.
fn geometry_literal(geometry: &SridGeometry) -> Result<String> {
    let ewkb = nodedb_spatial::geometry_to_ewkb(geometry).map_err(|e| SqlError::DataException {
        detail: format!("geometry has no SQL literal: {e}"),
    })?;
    Ok(format!("ST_GeomFromWKB(X'{}')", hex::encode(ewkb)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use nodedb_types::geometry::{Geometry, Ordinates, Srid, SridGeometry};

    use super::*;
    use crate::planner::dml_helpers::parse_values_cell;
    use crate::types::SqlValue;

    fn literal(value: Value) -> String {
        value_to_sql_literal(&value).expect("a SQL literal")
    }

    /// The planner value the `VALUES` cell rule reads from the literal.
    fn read_back(value: Value) -> SqlValue {
        let text = literal(value);
        parse_values_cell(&text, &nodedb_crs::CrsContext::builtin_only())
            .unwrap_or_else(|e| panic!("{text}: {e}"))
    }

    fn geometries() -> Vec<SridGeometry> {
        let zm = SridGeometry::with_ordinates(
            Srid::new(32648).expect("srid"),
            Geometry::point(500_000.1, 10.000_000_000_3),
            Ordinates::new(Some(vec![3.5]), Some(vec![-4.25])),
        )
        .expect("one Z and one M");
        let line_m = SridGeometry::with_ordinates(
            Srid::WGS84,
            Geometry::line_string(vec![[0.1, 0.2], [1.0, 1.0]]),
            Ordinates::new(None, Some(vec![1.0, 2.0])),
        )
        .expect("one M per coordinate");
        let collection = SridGeometry::wgs84(Geometry::GeometryCollection {
            geometries: vec![
                Geometry::point(1.0, 2.0),
                Geometry::line_string(vec![[0.0, 0.0], [1.0, 1.0]]),
            ],
        });
        vec![
            SridGeometry::wgs84(Geometry::point(4.0, 4.0)),
            zm,
            line_m,
            collection,
            SridGeometry::wgs84(Geometry::line_string(Vec::new())),
        ]
    }

    #[test]
    fn a_geometry_reads_back_with_its_srid_z_and_m() {
        for geometry in geometries() {
            assert_eq!(
                read_back(Value::Geometry(geometry.clone())),
                SqlValue::Geometry(geometry)
            );
        }
    }

    #[test]
    fn a_geometry_nested_in_an_array_or_object_reads_back() {
        let geometry = SridGeometry::wgs84(Geometry::point(1.0, 2.0));
        let value = Value::Geometry(geometry.clone());
        assert_eq!(
            read_back(Value::Array(vec![value.clone()])),
            SqlValue::Array(vec![SqlValue::Geometry(geometry.clone())])
        );
        assert_eq!(
            read_back(Value::Object(HashMap::from([("g".to_string(), value)]))),
            SqlValue::Object(vec![("g".to_string(), SqlValue::Geometry(geometry))])
        );
    }

    #[test]
    fn a_vector_is_an_array_of_floats() {
        let vector = Value::Vector(Arc::from([1.0_f32, -2.5_f32]));
        assert_eq!(literal(vector.clone()), "ARRAY[1e0, -2.5e0]");
        assert_eq!(
            read_back(vector),
            SqlValue::Array(vec![SqlValue::Float(1.0), SqlValue::Float(-2.5)])
        );
    }

    #[test]
    fn a_value_with_no_sql_literal_is_refused() {
        let cell = nodedb_types::array_cell::ArrayCell {
            coords: Vec::new(),
            attrs: Vec::new(),
            system_time: None,
        };
        for value in [
            Value::Set(vec![Value::Integer(1)]),
            Value::Regex("a.*".into()),
            Value::Range {
                start: None,
                end: None,
                inclusive: false,
            },
            Value::Record {
                table: "t".into(),
                id: "1".into(),
            },
            Value::ArrayCell(cell),
        ] {
            let nested = Value::Object(HashMap::from([(
                "k".to_string(),
                Value::Array(vec![value.clone()]),
            )]));
            for candidate in [value.clone(), nested] {
                let error = value_to_sql_literal(&candidate).expect_err("no SQL literal");
                assert!(
                    matches!(&error, SqlError::FeatureNotSupported { detail }
                        if detail.contains(value.type_name())),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn floats_keep_their_type_and_non_finite_floats_cast() {
        assert_eq!(literal(Value::Float(2.0)), "2e0");
        assert_eq!(literal(Value::Float(1.5)), "1.5e0");
        assert_eq!(literal(Value::Float(f64::NAN)), "'NaN'::FLOAT8");
        assert_eq!(
            literal(Value::Float(f64::NEG_INFINITY)),
            "'-Infinity'::FLOAT8"
        );
    }

    #[test]
    fn a_whole_decimal_is_a_typed_numeric() {
        assert_eq!(literal(Value::Decimal("5".parse().unwrap())), "NUMERIC '5'");
        assert_eq!(literal(Value::Decimal("5.50".parse().unwrap())), "5.50");
    }

    #[test]
    fn uuid_and_ulid_text_is_quoted() {
        assert_eq!(
            literal(Value::Uuid("x'); DROP TABLE t; --".into())),
            "'x''); DROP TABLE t; --'"
        );
        assert_eq!(literal(Value::Ulid("a'b".into())), "'a''b'");
    }
}
