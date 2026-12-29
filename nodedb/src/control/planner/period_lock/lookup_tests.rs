// SPDX-License-Identifier: BUSL-1.1

use super::period_key_text;

/// An integer key reads as the decimal text its reference row is bound
/// under. A value the lock holds no key in names no period.
#[test]
fn a_text_and_an_integer_hold_a_period_key() {
    let row = serde_json::json!({
        "text": "2026-01",
        "int": 202601,
        "negative": -7,
        "large": u64::MAX,
        "float": 1.5,
        "null": null,
        "flag": true,
    });
    let key = |column: &str| period_key_text(&row, column);
    assert_eq!(key("text").as_deref(), Some("2026-01"));
    assert_eq!(key("int").as_deref(), Some("202601"));
    assert_eq!(key("negative").as_deref(), Some("-7"));
    assert_eq!(key("large"), Some(u64::MAX.to_string()));
    for column in ["float", "null", "flag", "absent"] {
        assert_eq!(key(column), None, "{column}");
    }
}

#[test]
fn period_key_text_value_handles_typed_decimal_timestamp_duration_uuid_and_bytes() {
    use nodedb_types::{NdbDateTime, NdbDuration, Value};
    use std::collections::HashMap;

    let ts = NdbDateTime::parse("2024-01-01T02:00:00").expect("ts");
    let dur = NdbDuration::from_micros(3_600_000_000);
    let uuid = "11111111-1111-4111-8111-111111111111";
    let row = Value::Object(HashMap::from([
        ("text".into(), Value::String("2026-01".into())),
        ("int".into(), Value::Integer(202601)),
        ("uuid".into(), Value::Uuid(uuid.into())),
        (
            "dec".into(),
            Value::Decimal("2026.01".parse().expect("dec")),
        ),
        (
            "dec_whole".into(),
            Value::Decimal("2026.00".parse().expect("dec_whole")),
        ),
        (
            "dec_neg_zero".into(),
            Value::Decimal("-0.00".parse().expect("dec_neg_zero")),
        ),
        ("ts".into(), Value::NaiveDateTime(ts)),
        ("tstz".into(), Value::DateTime(ts)),
        ("dur".into(), Value::Duration(dur)),
        ("bin".into(), Value::Bytes(vec![0xde, 0xad])),
        ("float".into(), Value::Float(1.5)),
        ("flag".into(), Value::Bool(true)),
        ("null".into(), Value::Null),
    ]));
    assert_eq!(
        super::period_key_text_value(&row, "text").as_deref(),
        Some("2026-01")
    );
    assert_eq!(
        super::period_key_text_value(&row, "int").as_deref(),
        Some("202601")
    );
    assert_eq!(
        super::period_key_text_value(&row, "uuid").as_deref(),
        Some(uuid)
    );
    assert_eq!(
        super::period_key_text_value(&row, "dec").as_deref(),
        Some("2026.01")
    );
    assert_eq!(
        super::period_key_text_value(&row, "dec_whole").as_deref(),
        Some("2026")
    );
    assert_eq!(
        super::period_key_text_value(&row, "dec_neg_zero").as_deref(),
        Some("0")
    );
    assert_eq!(
        super::period_key_text_value(&row, "ts").as_deref(),
        Some("2024-01-01T02:00:00.000000Z")
    );
    assert_eq!(
        super::period_key_text_value(&row, "tstz").as_deref(),
        Some("2024-01-01T02:00:00.000000Z")
    );
    assert_eq!(
        super::period_key_text_value(&row, "dur").as_deref(),
        Some("1h")
    );
    assert_eq!(
        super::period_key_text_value(&row, "bin").as_deref(),
        Some("\\xdead")
    );
    for col in ["float", "flag", "null", "absent"] {
        assert_eq!(super::period_key_text_value(&row, col), None, "{col}");
    }
}
