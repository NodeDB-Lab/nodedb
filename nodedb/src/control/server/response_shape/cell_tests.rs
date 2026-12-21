use nodedb_types::error::ErrorCode;

use super::*;

/// The one instant these tests use: 2020-03-05T10:00:00Z.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

/// Every scalar except bytes and finite floats renders the same text its
/// wire JSON renders to, so the direct arms and the JSON edge cannot
/// drift apart. Bytes are base64 in JSON and `\x` hex in PostgreSQL text.
/// A finite float is a JSON number in JSON and `float8out` text here. A decimal is its exact
/// digits and scale in both: a JSON string, never an `f64` number.
#[test]
fn scalar_text_matches_the_wire_json_text() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    let scalars = [
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        Value::Integer(42),
        Value::Integer(-7),
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::String("hello".into()),
        Value::DateTime(at),
        Value::NaiveDateTime(at),
        Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        Value::Duration(nodedb_types::NdbDuration::from_micros(1_500_000)),
        Value::Decimal("1.50".parse().unwrap()),
        Value::Decimal("12345678901234567.89".parse().unwrap()),
        Value::Array(vec![Value::Integer(1), Value::Bool(true)]),
        Value::Range {
            start: None,
            end: None,
            inclusive: false,
        },
    ];
    for (index, v) in scalars.iter().enumerate() {
        assert_eq!(
            cell_text(v),
            wire_json_text(&value_to_wire_json(v)),
            "scalar {index} must render the same text either way"
        );
    }
}

/// The pinned text of the scalars pgwire renders most.
#[test]
fn scalar_text_is_the_postgres_text_form() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    assert_eq!(cell_text(&Value::Null), None);
    assert_eq!(cell_text(&Value::Bool(true)).as_deref(), Some("t"));
    assert_eq!(cell_text(&Value::Bool(false)).as_deref(), Some("f"));
    assert_eq!(cell_text(&Value::Integer(42)).as_deref(), Some("42"));
    // `float8out`: shortest digits, no trailing `.0`, an exponent past
    // 15 digits.
    assert_eq!(cell_text(&Value::Float(0.0)).as_deref(), Some("0"));
    assert_eq!(cell_text(&Value::Float(7.0)).as_deref(), Some("7"));
    assert_eq!(cell_text(&Value::Float(1.5)).as_deref(), Some("1.5"));
    assert_eq!(cell_text(&Value::Float(1e20)).as_deref(), Some("1e+20"));
    assert_eq!(cell_text(&Value::Float(f64::NAN)).as_deref(), Some("NaN"));
    assert_eq!(
        cell_text(&Value::Float(f64::INFINITY)).as_deref(),
        Some("Infinity")
    );
    assert_eq!(
        cell_text(&Value::Float(f64::NEG_INFINITY)).as_deref(),
        Some("-Infinity")
    );
    assert_eq!(cell_text(&Value::String("x".into())).as_deref(), Some("x"));
    assert_eq!(
        cell_text(&Value::Bytes(vec![0, 255, 7])).as_deref(),
        Some("\\x00ff07")
    );
    assert_eq!(cell_text(&Value::Bytes(Vec::new())).as_deref(), Some("\\x"));
    assert_eq!(
        cell_text(&Value::Decimal(rust_decimal::Decimal::new(110, 2))).as_deref(),
        Some("1.10")
    );
    assert_eq!(
        cell_text(&Value::Decimal(
            "0.1234567890123456789012345678".parse().expect("decimal")
        ))
        .as_deref(),
        Some("0.1234567890123456789012345678")
    );
    assert_eq!(
        cell_text(&Value::NaiveDateTime(at)).as_deref(),
        Some("2020-03-05T10:00:00.000000Z")
    );
}

/// A typed instant is itself, whichever kind it is.
#[test]
fn instant_of_reads_a_typed_instant() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    assert_eq!(instant_of(&Value::DateTime(at), "ts").expect("instant"), at);
    assert_eq!(
        instant_of(&Value::NaiveDateTime(at), "ts").expect("instant"),
        at
    );
}

/// An ISO-8601 string, with or without the `T` separator, is the instant
/// it denotes.
#[test]
fn instant_of_parses_iso8601_text() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    for text in [
        "2020-03-05 10:00:00",
        "2020-03-05T10:00:00Z",
        "2020-03-05T10:00:00.000000Z",
    ] {
        assert_eq!(
            instant_of(&Value::String(text.into()), "ts").expect("parses"),
            at,
            "{text} must parse to the instant"
        );
    }
}

/// An integer under a timestamp column is refused, and the error names
/// the column and the shape.
#[test]
fn instant_of_refuses_an_integer() {
    let err = instant_of(&Value::Integer(EARLY_MICROS), "created_at")
        .expect_err("an integer carries no unit");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION);
    assert!(
        err.message()
            .contains("column \"created_at\" holds an integer where a timestamp is required"),
        "message must name the column and the shape, got: {}",
        err.message()
    );
}

/// Text that is not a timestamp is refused, and the error names it.
#[test]
fn instant_of_refuses_text_that_does_not_parse() {
    let err = instant_of(&Value::String("yesterday".into()), "ts")
        .expect_err("free text is not an instant");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION);
    assert!(
        err.message()
            .contains("column \"ts\" holds text that is not a timestamp"),
        "message must name the column, got: {}",
        err.message()
    );
    assert!(err.message().contains("yesterday"));
}
