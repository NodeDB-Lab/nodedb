// SPDX-License-Identifier: BUSL-1.1

use super::*;
use nodedb_types::columnar::{ColumnDef, StrictSchema};

fn test_schema() -> StrictSchema {
    StrictSchema {
        columns: vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("age", ColumnType::Int64),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    }
}

#[test]
fn roundtrip_via_value() {
    let schema = test_schema();
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u1".into()));
    map.insert("name".into(), Value::String("Alice".into()));
    map.insert("age".into(), Value::Integer(30));

    let tuple_bytes =
        super::super::encode::value_to_binary_tuple(&Value::Object(map), &schema, "docs").unwrap();
    let decoded = super::super::decode::binary_tuple_to_json(&tuple_bytes, &schema).unwrap();
    assert_eq!(decoded["id"], "u1");
    assert_eq!(decoded["name"], "Alice");
    assert_eq!(decoded["age"], 30);
}

#[test]
fn nullable_field_omitted() {
    let schema = test_schema();
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u2".into()));
    map.insert("name".into(), Value::String("Bob".into()));

    let tuple_bytes =
        super::super::encode::value_to_binary_tuple(&Value::Object(map), &schema, "docs").unwrap();
    let decoded = super::super::decode::binary_tuple_to_json(&tuple_bytes, &schema).unwrap();
    assert_eq!(decoded["id"], "u2");
    assert!(decoded["age"].is_null());
}

#[test]
fn non_nullable_missing_errors() {
    let schema = test_schema();
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u3".into()));

    let result = super::super::encode::value_to_binary_tuple(&Value::Object(map), &schema, "docs");
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("NOT NULL"));
}

#[test]
fn bitemporal_value_roundtrip() {
    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
    ])
    .unwrap();
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u1".into()));
    map.insert("name".into(), Value::String("Alice".into()));

    let tuple = super::super::encode::value_to_binary_tuple_bitemporal(
        &Value::Object(map),
        &schema,
        1_700_000_000_000,
        0,
        i64::MAX,
        "docs",
    )
    .unwrap();

    let decoder = nodedb_strict::TupleDecoder::new(&schema);
    let (sys, vf, vu) = decoder.extract_bitemporal_timestamps(&tuple).unwrap();
    assert_eq!(sys, 1_700_000_000_000);
    assert_eq!(vf, 0);
    assert_eq!(vu, i64::MAX);
    assert_eq!(
        decoder.extract_by_name(&tuple, "id").unwrap(),
        Value::String("u1".into())
    );
}

#[test]
fn bitemporal_encode_rejects_non_bitemporal_schema() {
    let schema = test_schema();
    let map = std::collections::HashMap::new();
    let result = super::super::encode::value_to_binary_tuple_bitemporal(
        &Value::Object(map),
        &schema,
        0,
        0,
        0,
        "docs",
    );
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("not bitemporal"));
}

fn dec(text: &str) -> rust_decimal::Decimal {
    text.parse().expect("test decimal parses")
}

fn decimal(precision: i64, scale: i64) -> ColumnType {
    ColumnType::Decimal(Some(
        nodedb_types::columnar::DecimalTypmod::new(precision, scale).expect("test typmod is valid"),
    ))
}

/// Coerce `val` into a nullable column of `col_type` with no width.
fn coerce_typed(val: &Value, col_type: &ColumnType, name: &str) -> crate::Result<Value> {
    coerce_value(val, &ColumnDef::nullable(name, *col_type))
}

/// Coerce `val` into a nullable column declared as `declared`.
fn coerce_declared_as(val: &Value, declared: &str) -> crate::Result<Value> {
    let col_type: ColumnType = declared.parse().expect("declared type parses");
    coerce_value(
        val,
        &ColumnDef::nullable("v", col_type).with_declared_width(declared),
    )
}

/// A value rounds to the declared scale, half away from zero, and carries
/// exactly that many fractional digits.
#[test]
fn decimal_rounds_to_scale_half_away_from_zero() {
    for (input, expected) in [
        ("1.005", "1.01"),
        ("-1.005", "-1.01"),
        ("1.004", "1.00"),
        ("12.5", "12.50"),
        ("999.994", "999.99"),
    ] {
        let got = coerce_typed(&Value::Decimal(dec(input)), &decimal(5, 2), "d").unwrap();
        let Value::Decimal(d) = got else {
            panic!("{input}: expected a decimal, got {got:?}");
        };
        assert_eq!(d.to_string(), expected, "{input}");
    }
    let from_text = coerce_typed(&Value::String("1.005".into()), &decimal(5, 2), "d").unwrap();
    assert_eq!(from_text, Value::Decimal(dec("1.01")));
    let from_int = coerce_typed(&Value::Integer(7), &decimal(5, 2), "d").unwrap();
    assert_eq!(from_int, Value::Decimal(dec("7.00")));
}

/// A value whose rounded integer part has more than `precision - scale`
/// digits is refused as numeric value out of range.
#[test]
fn decimal_past_precision_is_numeric_out_of_range() {
    for input in ["123456.789", "1000", "999.995", "-1000.00"] {
        let err = coerce_typed(&Value::Decimal(dec(input)), &decimal(5, 2), "d").expect_err(input);
        assert!(
            matches!(err, crate::Error::NumericValueOutOfRange { .. }),
            "{input}: {err:?}"
        );
    }
    let err = coerce_typed(&Value::Decimal(dec("0.995")), &decimal(2, 2), "d").unwrap_err();
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
    assert_eq!(
        coerce_typed(&Value::Decimal(dec("0.994")), &decimal(2, 2), "d").unwrap(),
        Value::Decimal(dec("0.99"))
    );
}

/// A plain `DECIMAL` keeps every digit it is given.
#[test]
fn unconstrained_decimal_is_not_limited() {
    let wide = dec("12345678901234567890.123456789");
    assert_eq!(
        coerce_typed(&Value::Decimal(wide), &ColumnType::Decimal(None), "d").unwrap(),
        Value::Decimal(wide)
    );
}

/// A strict or columnar `SMALLINT` column refuses a value past `i16`, in
/// every form the value arrives in, as numeric value out of range.
#[test]
fn smallint_column_refuses_a_value_past_its_width() {
    assert_eq!(
        coerce_declared_as(&Value::Integer(32767), "SMALLINT").expect("fits"),
        Value::Integer(32767)
    );
    for value in [
        Value::Integer(40000),
        Value::Integer(-40000),
        Value::Float(40000.0),
        Value::String("40000".into()),
        Value::Decimal(dec("40000")),
    ] {
        let err = coerce_declared_as(&value, "SMALLINT").expect_err("past smallint");
        assert!(
            matches!(err, crate::Error::NumericValueOutOfRange { .. }),
            "{value:?}: {err:?}"
        );
    }
    let err = coerce_declared_as(&Value::Integer(i64::from(i32::MAX) + 1), "INTEGER")
        .expect_err("past integer");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
    assert_eq!(
        coerce_declared_as(&Value::Integer(40000), "BIGINT").expect("fits bigint"),
        Value::Integer(40000)
    );
}

/// A `REAL` column refuses a finite value past `f32` and accepts one it
/// rounds. A `DOUBLE PRECISION` column holds the same value.
#[test]
fn real_column_refuses_only_an_overflow() {
    let err = coerce_declared_as(&Value::Float(1e39), "REAL").expect_err("past f32");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
    assert_eq!(
        coerce_declared_as(&Value::Float(1.1), "REAL").expect("rounds"),
        Value::Float(1.1)
    );
    assert_eq!(
        coerce_declared_as(&Value::Float(1e39), "DOUBLE PRECISION").expect("fits f64"),
        Value::Float(1e39)
    );
}

/// The strict encoder applies the width: a row with an out-of-range
/// `SMALLINT` cell does not encode.
#[test]
fn strict_encoder_refuses_a_row_past_a_declared_width() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64).with_declared_width("SMALLINT"),
    ])
    .expect("valid schema");
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("a".into()));
    map.insert("v".into(), Value::Integer(40000));
    let err = super::super::encode::value_to_binary_tuple(&Value::Object(map), &schema, "c")
        .expect_err("past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

/// A float epoch-millisecond count keeps its fraction to the microsecond.
/// NaN, an infinity, and a value past the range overflow the instant.
#[test]
fn float_timestamp_is_exact_or_refused() {
    for col_type in [ColumnType::Timestamp, ColumnType::Timestamptz] {
        let got = coerce_typed(&Value::Float(1.5), &col_type, "t").unwrap();
        let (Value::NaiveDateTime(dt) | Value::DateTime(dt)) = got else {
            panic!("expected an instant, got {got:?}");
        };
        assert_eq!(dt.micros, 1_500);
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e300] {
            let err = coerce_typed(&Value::Float(bad), &col_type, "t").expect_err("refused");
            assert!(
                matches!(err, crate::Error::DatetimeFieldOverflow { .. }),
                "{err:?}"
            );
        }
    }
}

/// The SQLSTATE `crate::Error` variant a refusal carries.
fn refusal_kind(err: &crate::Error) -> &'static str {
    match err {
        crate::Error::InvalidTextRepresentation { .. } => "22P02",
        crate::Error::NumericValueOutOfRange { .. } => "22003",
        crate::Error::DatatypeMismatch { .. } => "42804",
        crate::Error::DataException { .. } => "22000",
        crate::Error::InvalidDatetimeFormat { .. } => "22007",
        crate::Error::DatetimeFieldOverflow { .. } => "22008",
        other => panic!("not a value refusal: {other:?}"),
    }
}

/// Each refusal carries the SQLSTATE PostgreSQL gives the same
/// assignment, and its message names the column, the value and the type.
#[test]
fn value_refusals_carry_their_postgres_sqlstate() {
    let text = |s: &str| Value::String(s.into());
    let cases: Vec<(Value, ColumnType, &str, &str)> = vec![
        (text("x"), ColumnType::Int64, "22P02", "'x'"),
        (text("2.5"), ColumnType::Int64, "22P02", "'2.5'"),
        (
            text("99999999999999999999"),
            ColumnType::Int64,
            "22003",
            "99999999999999999999",
        ),
        (Value::Float(2.5), ColumnType::Int64, "42804", "2.5"),
        (Value::Float(f64::NAN), ColumnType::Int64, "22003", "NaN"),
        (
            Value::Float(1e19),
            ColumnType::Int64,
            "22003",
            "10000000000000000000",
        ),
        (
            Value::Decimal(dec("2.5")),
            ColumnType::Int64,
            "42804",
            "2.5",
        ),
        (
            Value::Decimal(dec("18446744073709551615")),
            ColumnType::Int64,
            "22003",
            "18446744073709551615",
        ),
        (Value::Bool(true), ColumnType::Int64, "42804", "Bool(true)"),
        (text("abc"), ColumnType::Float64, "22P02", "'abc'"),
        (
            Value::Bool(true),
            ColumnType::Float64,
            "42804",
            "Bool(true)",
        ),
        (text("maybe"), ColumnType::Bool, "22P02", "'maybe'"),
        (
            Value::Array(vec![Value::Integer(1)]),
            ColumnType::Bool,
            "42804",
            "Array",
        ),
        (
            Value::Array(vec![text("a")]),
            ColumnType::Ulid,
            "42804",
            "Array",
        ),
        (Value::Integer(1), ColumnType::Bytes, "42804", "Integer(1)"),
        (text("1.2.3"), ColumnType::Decimal(None), "22P02", "'1.2.3'"),
        (
            Value::Float(f64::INFINITY),
            ColumnType::Decimal(None),
            "22003",
            "inf",
        ),
        (
            text("not a date"),
            ColumnType::Timestamp,
            "22007",
            "'not a date'",
        ),
        (
            text("not a date"),
            ColumnType::Timestamptz,
            "22007",
            "'not a date'",
        ),
        (
            Value::Bool(true),
            ColumnType::Timestamptz,
            "42804",
            "Bool(true)",
        ),
        (
            Value::Integer(i64::MAX),
            ColumnType::Timestamp,
            "22008",
            "9223372036854775807",
        ),
        (
            text("9223372036854775807"),
            ColumnType::Timestamptz,
            "22008",
            "9223372036854775807",
        ),
        (
            Value::Float(f64::NAN),
            ColumnType::Timestamp,
            "22008",
            "NaN",
        ),
        (text("soon"), ColumnType::Duration, "22P02", "'soon'"),
        (
            Value::Integer(1),
            ColumnType::Geometry,
            "42804",
            "Integer(1)",
        ),
        (
            Value::Array(vec![Value::Float(0.5)]),
            ColumnType::Vector(2),
            "22000",
            "1 elements",
        ),
        (
            Value::Array(vec![Value::Float(0.5), text("x")]),
            ColumnType::Vector(2),
            "42804",
            "String(\"x\")",
        ),
    ];
    for (value, col_type, sqlstate, shown) in cases {
        let err = coerce_typed(&value, &col_type, "c").expect_err("refused");
        assert_eq!(
            refusal_kind(&err),
            sqlstate,
            "{value:?} into {col_type}: {err:?}"
        );
        let message = err.to_string();
        assert!(message.contains("'c'"), "names the column: {message}");
        assert!(message.contains(shown), "names the value: {message}");
    }
}

#[test]
fn unknown_field_errors() {
    let schema = test_schema();
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u4".into()));
    map.insert("name".into(), Value::String("Eve".into()));
    map.insert("extra".into(), Value::String("boom".into()));

    let result = super::super::encode::value_to_binary_tuple(&Value::Object(map), &schema, "docs");
    assert!(result.is_err());
    let msg = result.unwrap_err().to_string();
    assert!(msg.contains("\"extra\"") && msg.contains("does not exist"));
}

#[test]
fn bytes_round_trip_uses_unpadded_base64() {
    assert_eq!(
        value_to_json(&Value::Bytes(vec![1, 2])),
        serde_json::json!("AQI")
    );
    assert_eq!(
        coerce_typed(&Value::String("AQI".into()), &ColumnType::Bytes, "b").unwrap(),
        Value::Bytes(vec![1, 2])
    );
    assert_eq!(
        coerce_typed(&Value::String("AQI=".into()), &ColumnType::Bytes, "b").unwrap(),
        Value::Bytes(vec![1, 2])
    );
}

#[test]
fn timestamp_array_in_text_column_uses_pg_timestamp_syntax() {
    let dt = nodedb_types::NdbDateTime::parse("2024-01-01T00:00:00Z").unwrap();
    assert_eq!(
        coerce_typed(
            &Value::Array(vec![Value::NaiveDateTime(dt), Value::DateTime(dt)]),
            &ColumnType::String,
            "s",
        )
        .unwrap(),
        Value::String(r#"{"2024-01-01 00:00:00","2024-01-01 00:00:00+00"}"#.into())
    );
}

#[test]
fn bytes_hex_prefix_is_parsed_strictly() {
    assert_eq!(
        coerce_typed(&Value::String("\\x6162".into()), &ColumnType::Bytes, "b").unwrap(),
        Value::Bytes(vec![0x61, 0x62])
    );
    assert!(coerce_typed(&Value::String("\\xzz".into()), &ColumnType::Bytes, "b").is_err());
}

#[test]
fn sparse_vector_rejects_invalid_literals_and_wrong_types() {
    assert_eq!(
        coerce_typed(
            &Value::String("{1: 2.5, 3: 1.0}".into()),
            &ColumnType::SparseVector,
            "terms",
        )
        .unwrap(),
        Value::String("{1: 2.5, 3: 1.0}".into())
    );
    for bad in ["not-a-vector", "{abc: 1.0}", "1:2", "{1: NaN}"] {
        let err = coerce_typed(
            &Value::String(bad.into()),
            &ColumnType::SparseVector,
            "terms",
        )
        .expect_err(bad);
        assert!(
            matches!(err, crate::Error::InvalidTextRepresentation { .. }),
            "{bad}: expected 22P02, got {err:?}"
        );
    }
    let err = coerce_typed(&Value::Integer(42), &ColumnType::SparseVector, "terms")
        .expect_err("integer must be rejected for SPARSEVECTOR");
    assert!(matches!(err, crate::Error::DatatypeMismatch { .. }));
}

#[test]
fn uuid_canonicalizes_to_lowercase_and_refuses_invalid_values() {
    let upper = "550E8400-E29B-41D4-A716-446655440000";
    let lower = "550e8400-e29b-41d4-a716-446655440000";
    assert_eq!(
        coerce_typed(&Value::String(upper.into()), &ColumnType::Uuid, "u").unwrap(),
        Value::Uuid(lower.into())
    );
    assert_eq!(
        coerce_typed(&Value::Uuid(upper.into()), &ColumnType::Uuid, "u").unwrap(),
        Value::Uuid(lower.into())
    );
    let bad = coerce_typed(&Value::String("not-a-uuid".into()), &ColumnType::Uuid, "u")
        .expect_err("invalid uuid text must fail");
    assert!(matches!(
        bad,
        crate::Error::InvalidTextRepresentation { .. }
    ));
    let wrong = coerce_typed(&Value::Integer(7), &ColumnType::Uuid, "u")
        .expect_err("integer must be rejected for UUID");
    assert!(matches!(wrong, crate::Error::DatatypeMismatch { .. }));
}

#[test]
fn duration_parses_interval_text_and_refuses_invalid_text() {
    let two_hours = nodedb_types::NdbDuration::from_hours(2).expect("2 hours");
    assert_eq!(
        coerce_typed(
            &Value::String("02:00:00".into()),
            &ColumnType::Duration,
            "d",
        )
        .unwrap(),
        Value::Duration(two_hours)
    );
    assert_eq!(
        coerce_typed(&Value::String("2 hours".into()), &ColumnType::Duration, "d",).unwrap(),
        Value::Duration(two_hours)
    );
    let bad = coerce_typed(&Value::String("soon".into()), &ColumnType::Duration, "d")
        .expect_err("invalid duration text must fail");
    assert!(matches!(
        bad,
        crate::Error::InvalidTextRepresentation { .. }
    ));
}
