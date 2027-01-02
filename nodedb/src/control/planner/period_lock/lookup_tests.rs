// SPDX-License-Identifier: BUSL-1.1

use super::period_key_text_value;

/// An integer key reads as the decimal text its reference row is bound
/// under. A value the lock holds no key in names no period.
#[test]
fn a_text_and_an_integer_hold_a_period_key() {
    let row = nodedb_types::Value::from(serde_json::json!({
        "text": "2026-01",
        "int": 202601,
        "negative": -7,
        "large": u64::MAX,
        "float": 1.5,
        "null": null,
        "flag": true,
    }));
    let key = |column: &str| period_key_text_value(&row, column);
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
        Some("01:00:00")
    );
    assert_eq!(
        super::period_key_text_value(&row, "bin").as_deref(),
        Some("\\xdead")
    );
    for col in ["float", "flag", "null", "absent"] {
        assert_eq!(super::period_key_text_value(&row, col), None, "{col}");
    }
}

#[test]
fn body_period_key_evaluates_generated_and_coerces_uuid_and_int() {
    use crate::control::planner::materialized_sum::SourceCoercer;
    use nodedb_physical::physical_plan::GeneratedColumnSpec;
    use nodedb_query::expr::SqlExpr;
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use std::collections::HashMap;

    let crs = nodedb_crs::CrsContext::builtin_only();
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("raw_fp", ColumnType::String),
        ColumnDef::nullable("fp", ColumnType::String),
        ColumnDef::nullable("u", ColumnType::Uuid),
        ColumnDef::nullable("i", ColumnType::Int64),
    ])
    .expect("schema");
    let gen_spec = GeneratedColumnSpec {
        name: "fp".to_string(),
        expr: SqlExpr::Function {
            name: "lower".to_string(),
            args: vec![SqlExpr::Column("raw_fp".to_string())],
        },
        depends_on: vec!["raw_fp".to_string()],
    };
    let coercer = SourceCoercer::strict(schema, vec![gen_spec]).expect("coercer");
    let body = zerompk::to_msgpack_vec(&Value::Object(HashMap::from([
        ("id".to_string(), Value::Integer(1)),
        ("raw_fp".to_string(), Value::String("2026-Q1".into())),
        (
            "u".to_string(),
            Value::String("550E8400-E29B-41D4-A716-446655440000".into()),
        ),
        ("i".to_string(), Value::Decimal("2.0".parse().expect("dec"))),
    ])))
    .expect("encode");

    assert_eq!(
        super::body_period_key(&coercer, &body, "fp", &crs)
            .expect("gen")
            .as_deref(),
        Some("2026-q1")
    );
    assert_eq!(
        super::body_period_key(&coercer, &body, "u", &crs)
            .expect("uuid")
            .as_deref(),
        Some("550e8400-e29b-41d4-a716-446655440000")
    );
    assert_eq!(
        super::body_period_key(&coercer, &body, "i", &crs)
            .expect("int")
            .as_deref(),
        Some("2")
    );
}

#[test]
fn reference_status_extracts_text_from_typed_row() {
    use nodedb_types::Value;
    use std::collections::HashMap;

    let row = Value::Object(HashMap::from([
        ("status".into(), Value::String("OPEN".into())),
        ("num".into(), Value::Integer(1)),
        ("empty".into(), Value::Null),
    ]));
    assert_eq!(super::reference_status(&row, "status"), Some("OPEN"));
    assert_eq!(super::reference_status(&row, "num"), None);
    assert_eq!(super::reference_status(&row, "empty"), None);
    assert_eq!(super::reference_status(&row, "missing"), None);
    assert_eq!(super::reference_status(&Value::Null, "status"), None);
}
