use std::sync::Arc;

use pgwire::api::results::FieldInfo;

use super::*;
use crate::control::server::pgwire::types::wire_type::result_field;

/// The one instant these tests use: 2020-03-05T10:00:00Z.
const EARLY_MICROS: i64 = 1_583_402_400_000_000;

/// Encode one cell under a one-column schema and return its raw field
/// bytes, or `None` for SQL NULL.
fn encode_one(ct: DdlColType, format: FieldFormat, v: &Value) -> PgWireResult<Option<Vec<u8>>> {
    let schema: Arc<Vec<FieldInfo>> = Arc::new(vec![result_field("c", ct, format)]);
    let mut encoder = DataRowEncoder::new(schema);
    encode_cell(&mut encoder, "c", ct, format, v)?;
    let row = encoder.take_row();
    let data = &row.data;
    let len = i32::from_be_bytes([data[0], data[1], data[2], data[3]]);
    if len < 0 {
        return Ok(None);
    }
    Ok(Some(data[4..4 + len as usize].to_vec()))
}

fn encode_text(ct: DdlColType, v: &Value) -> PgWireResult<Option<String>> {
    Ok(encode_one(ct, FieldFormat::Text, v)?
        .map(|b| String::from_utf8(b).expect("text cell is UTF-8")))
}

/// The SQLSTATE and message an encode error carries.
fn error_of(err: PgWireError) -> (String, String) {
    let PgWireError::UserError(info) = err else {
        panic!("expected a UserError, got {err:?}");
    };
    (info.code.clone(), info.message.clone())
}

#[test]
fn null_is_sql_null_under_every_type_and_format() {
    for ct in [
        DdlColType::Text,
        DdlColType::Int8,
        DdlColType::Float8,
        DdlColType::Bool,
        DdlColType::Timestamp,
    ] {
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            assert_eq!(
                encode_one(ct, format, &Value::Null).expect("null encodes"),
                None,
                "{ct:?}/{format:?} must encode NULL"
            );
        }
    }
}

/// An integer under a timestamp column is an error naming the column,
/// under both formats.
#[test]
fn integer_under_timestamp_is_an_error_naming_the_column() {
    for ct in [DdlColType::Timestamp, DdlColType::Timestamptz] {
        for format in [FieldFormat::Text, FieldFormat::Binary] {
            let err = encode_one(ct, format, &Value::Integer(EARLY_MICROS))
                .expect_err("an integer carries no unit");
            let (_, message) = error_of(err);
            assert!(
                message.contains("column \"c\" holds an integer where a timestamp is required"),
                "{ct:?}/{format:?}: {message}"
            );
        }
    }
}

#[test]
fn typed_instant_under_timestamp_renders_pg_text() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    assert_eq!(
        encode_text(DdlColType::Timestamp, &Value::NaiveDateTime(at))
            .expect("encodes")
            .as_deref(),
        Some("2020-03-05 10:00:00")
    );
    assert_eq!(
        encode_text(DdlColType::Timestamptz, &Value::DateTime(at))
            .expect("encodes")
            .as_deref(),
        Some("2020-03-05 10:00:00+00")
    );
    let with_micros = NdbDateTime::from_micros(EARLY_MICROS + 123_400);
    assert_eq!(
        encode_text(DdlColType::Timestamp, &Value::NaiveDateTime(with_micros))
            .expect("encodes")
            .as_deref(),
        Some("2020-03-05 10:00:00.1234")
    );
    assert_eq!(
        encode_text(DdlColType::Timestamptz, &Value::DateTime(with_micros))
            .expect("encodes")
            .as_deref(),
        Some("2020-03-05 10:00:00.1234+00")
    );
}

/// An ISO string re-parses, so its rendering is canonical, not verbatim.
#[test]
fn iso_text_under_timestamp_renders_canonical_pg_text() {
    assert_eq!(
        encode_text(
            DdlColType::Timestamp,
            &Value::String("2020-03-05 10:00:00".into())
        )
        .expect("encodes")
        .as_deref(),
        Some("2020-03-05 10:00:00")
    );
}

/// Binary `timestamp` is a big-endian `i64` of microseconds since
/// 2000-01-01, under both timestamp types.
#[test]
fn binary_timestamp_is_pg_epoch_micros_big_endian() {
    let at = NdbDateTime::from_micros(EARLY_MICROS);
    let expected = (EARLY_MICROS - PG_EPOCH_OFFSET_MICROS)
        .to_be_bytes()
        .to_vec();
    assert_eq!(
        encode_one(
            DdlColType::Timestamp,
            FieldFormat::Binary,
            &Value::NaiveDateTime(at)
        )
        .expect("encodes"),
        Some(expected.clone())
    );
    assert_eq!(
        encode_one(
            DdlColType::Timestamptz,
            FieldFormat::Binary,
            &Value::DateTime(at)
        )
        .expect("encodes"),
        Some(expected)
    );
}

/// Binary `timestamp` reads back as the same instant through
/// postgres-types' own `SystemTime` decoder.
#[test]
fn binary_timestamp_round_trips_through_postgres_types() {
    use postgres_types::FromSql;

    let at = NdbDateTime::from_micros(EARLY_MICROS);
    let bytes = encode_one(
        DdlColType::Timestamp,
        FieldFormat::Binary,
        &Value::NaiveDateTime(at),
    )
    .expect("encodes")
    .expect("not null");
    let decoded = std::time::SystemTime::from_sql(&Type::TIMESTAMP, &bytes).expect("decodes");
    assert_eq!(
        decoded,
        std::time::UNIX_EPOCH + std::time::Duration::from_micros(EARLY_MICROS as u64)
    );
}

/// The text arms render the pinned PostgreSQL text forms.
#[test]
fn text_arms_render_postgres_text() {
    assert_eq!(
        encode_text(DdlColType::Bool, &Value::Bool(true))
            .expect("encodes")
            .as_deref(),
        Some("t")
    );
    assert_eq!(
        encode_text(DdlColType::Int8, &Value::Integer(42))
            .expect("encodes")
            .as_deref(),
        Some("42")
    );
    // A float renders as `float8out` text under a float8 or a text
    // column: shortest digits, no trailing `.0`.
    for ct in [DdlColType::Float8, DdlColType::Text] {
        for (f, want) in [(0.0, "0"), (7.0, "7"), (1e20, "1e+20"), (0.25, "0.25")] {
            assert_eq!(
                encode_text(ct, &Value::Float(f))
                    .expect("encodes")
                    .as_deref(),
                Some(want),
                "{ct:?}"
            );
        }
    }
    assert_eq!(
        encode_text(DdlColType::Text, &Value::Bytes(vec![0, 255, 7]))
            .expect("encodes")
            .as_deref(),
        Some("\\x00ff07")
    );
}

/// A `bytea` cell is `\x` lowercase hex under either requested format,
/// and a cell that is not bytes is the hex of its text bytes.
#[test]
fn bytea_renders_hex_text_under_either_format() {
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        let bytes = encode_one(DdlColType::Bytea, format, &Value::Bytes(vec![0, 0xAB, 7]))
            .expect("encodes")
            .expect("not null");
        assert_eq!(bytes, b"\\x00ab07".to_vec(), "{format:?}");
    }
    assert_eq!(
        encode_text(DdlColType::Bytea, &Value::Bytes(Vec::new()))
            .expect("encodes")
            .as_deref(),
        Some("\\x")
    );
    assert_eq!(
        encode_text(DdlColType::Bytea, &Value::String("hi".into()))
            .expect("encodes")
            .as_deref(),
        Some("\\x6869")
    );
}

/// `numeric` and `uuid` cells render their PostgreSQL text under either
/// requested format.
#[test]
fn numeric_and_uuid_render_text_under_either_format() {
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        assert_eq!(
            encode_one(
                DdlColType::Numeric,
                format,
                &Value::Decimal(rust_decimal::Decimal::new(1250, 2))
            )
            .expect("encodes"),
            Some(b"12.50".to_vec()),
            "{format:?}"
        );
        assert_eq!(
            encode_one(DdlColType::Uuid, format, &Value::Uuid(uuid.into())).expect("encodes"),
            Some(uuid.as_bytes().to_vec()),
            "{format:?}"
        );
    }
}

/// A float array cell renders its `{...}` literal under either requested
/// format, NULL and non-finite elements included.
#[test]
fn float_arrays_render_array_literals() {
    let v = Value::Array(vec![
        Value::Float(1.0),
        Value::Float(2.5),
        Value::Float(f64::NAN),
        Value::Null,
    ]);
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        for ct in [DdlColType::Float4Array, DdlColType::Float8Array] {
            assert_eq!(
                encode_one(ct, format, &v).expect("encodes"),
                Some(b"{1,2.5,NaN,NULL}".to_vec()),
                "{ct:?}/{format:?}"
            );
        }
    }
}

/// A `json` cell is its JSON text: a string cell is a quoted JSON string.
#[test]
fn json_renders_json_text() {
    assert_eq!(
        encode_text(DdlColType::Jsonb, &Value::String("x".into()))
            .expect("encodes")
            .as_deref(),
        Some("\"x\"")
    );
    assert_eq!(
        encode_text(
            DdlColType::Json,
            &Value::Array(vec![Value::Integer(1), Value::Bool(true)])
        )
        .expect("encodes")
        .as_deref(),
        Some("[1,true]")
    );
}

/// A finite `f64` beyond `f32` range is refused under `real`, in text
/// and binary alike.
#[test]
fn float4_overflow_is_refused_in_both_formats() {
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        let err = encode_one(DdlColType::Float4, format, &Value::Float(1e39))
            .expect_err("overflow must be refused");
        assert_eq!(error_of(err).0, "22003");
    }
}

/// A non-finite float renders the PostgreSQL text under the text
/// format, and its IEEE bits under the binary format.
#[test]
fn non_finite_floats_render_postgres_text_and_ieee_bits() {
    for ct in [DdlColType::Float8, DdlColType::Float4, DdlColType::Text] {
        for (f, text) in [
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(
                encode_text(ct, &Value::Float(f))
                    .expect("encodes")
                    .as_deref(),
                Some(text),
                "{ct:?}"
            );
        }
    }
    for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(
            encode_one(DdlColType::Float8, FieldFormat::Binary, &Value::Float(f)).expect("encodes"),
            Some(f.to_bits().to_be_bytes().to_vec())
        );
    }
    assert_eq!(
        encode_one(
            DdlColType::Float4,
            FieldFormat::Binary,
            &Value::Float(f64::INFINITY)
        )
        .expect("encodes"),
        Some(f32::INFINITY.to_bits().to_be_bytes().to_vec())
    );
}

/// A binary scalar column takes only its own shape.
#[test]
fn binary_scalar_shape_mismatch_is_an_error() {
    let text = Value::String("42".into());
    for (ct, expected) in [
        (DdlColType::Int8, "an integer"),
        (DdlColType::Int4, "an integer"),
        (DdlColType::Float8, "a float"),
        (DdlColType::Bool, "a bool"),
    ] {
        let err = encode_one(ct, FieldFormat::Binary, &text)
            .expect_err("text under a binary scalar column must be refused");
        let (code, message) = error_of(err);
        assert_eq!(
            code,
            nodedb_types::error::sqlstate::DATA_EXCEPTION,
            "{ct:?}"
        );
        assert!(
            message.contains(&format!("holds text where {expected} is required")),
            "{ct:?}: {message}"
        );
    }
}

/// Text under a text-format integer column renders verbatim: a
/// schemaless row can hold `"42"` under a declared `INT`.
#[test]
fn text_under_text_format_integer_renders_verbatim() {
    assert_eq!(
        encode_text(DdlColType::Int8, &Value::String("42".into()))
            .expect("encodes")
            .as_deref(),
        Some("42")
    );
}

/// Binary integer narrowing is range-checked.
#[test]
fn binary_narrowing_rejects_out_of_range() {
    let err = encode_one(
        DdlColType::Int2,
        FieldFormat::Binary,
        &Value::Integer(i16::MAX as i64 + 1),
    )
    .expect_err("out of range must be refused");
    assert_eq!(error_of(err).0, "22003");
    assert_eq!(
        encode_one(DdlColType::Int2, FieldFormat::Binary, &Value::Integer(7)).expect("encodes"),
        Some(7i16.to_be_bytes().to_vec())
    );
}
