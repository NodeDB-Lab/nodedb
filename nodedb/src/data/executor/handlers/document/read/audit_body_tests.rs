use super::*;
use nodedb_types::Value;

fn obj(pairs: &[(&str, Value)]) -> Vec<u8> {
    let mut m = std::collections::HashMap::new();
    for (k, v) in pairs {
        m.insert(k.to_string(), v.clone());
    }
    nodedb_types::value_to_msgpack(&Value::Object(m)).expect("encode object body")
}

fn decode(bytes: &[u8]) -> std::collections::HashMap<String, Value> {
    match crate::data::executor::doc_format::decode_document_value(bytes).expect("decode") {
        Value::Object(m) => m,
        other => panic!("expected object, got {other:?}"),
    }
}

#[test]
fn inject_adds_temporal_columns_and_preserves_body_fields() {
    let body = obj(&[
        ("v", Value::Integer(1)),
        ("name", Value::String("alice".into())),
    ]);
    // An ordinal inside millisecond 1_700_000_000_123 renders that
    // millisecond.
    let ordinal = 1_700_000_000_123 * nodedb_types::NANOS_PER_MS + 456_789;
    let out = inject_temporal_columns(&body, ordinal, 10, 20).unwrap();
    let m = decode(&out);
    assert_eq!(m.get("v"), Some(&Value::Integer(1)));
    assert_eq!(m.get("name"), Some(&Value::String("alice".into())));
    assert_eq!(m.get(TS_SYSTEM), Some(&Value::Integer(1_700_000_000_123)));
    assert_eq!(m.get(TS_VALID_FROM), Some(&Value::Integer(10)));
    assert_eq!(m.get(TS_VALID_UNTIL), Some(&Value::Integer(20)));
}

#[test]
fn inject_overwrites_any_preexisting_temporal_columns() {
    // A document that happens to carry temporal fields of its own must not
    // shadow the version's true temporal coordinates in the audit output.
    let body = obj(&[
        (TS_SYSTEM, Value::Integer(-1)),
        (TS_VALID_FROM, Value::Integer(-2)),
        (TS_VALID_UNTIL, Value::Integer(-3)),
        ("v", Value::Integer(2)),
    ]);
    let out = inject_temporal_columns(&body, 999 * nodedb_types::NANOS_PER_MS, 111, 222).unwrap();
    let m = decode(&out);
    assert_eq!(m.get(TS_SYSTEM), Some(&Value::Integer(999)));
    assert_eq!(m.get(TS_VALID_FROM), Some(&Value::Integer(111)));
    assert_eq!(m.get(TS_VALID_UNTIL), Some(&Value::Integer(222)));
    assert_eq!(m.get("v"), Some(&Value::Integer(2)));
}

#[test]
fn inject_surfaces_unbounded_valid_time_sentinels() {
    let body = obj(&[("v", Value::Integer(1))]);
    let out = inject_temporal_columns(&body, 5, i64::MIN, i64::MAX).unwrap();
    let m = decode(&out);
    assert_eq!(m.get(TS_VALID_FROM), Some(&Value::Integer(i64::MIN)));
    assert_eq!(m.get(TS_VALID_UNTIL), Some(&Value::Integer(i64::MAX)));
}

#[test]
fn inject_rejects_non_document_body() {
    let body = nodedb_types::value_to_msgpack(&Value::Integer(42)).unwrap();
    let stored = body.clone();
    let error = inject_temporal_columns(&body, 7, 8, 9).expect_err("non-document body");
    assert!(error.to_string().contains("audit-log scan"));
    assert_eq!(body, stored);
}

#[test]
fn native_audit_body_retains_nested_values() {
    let fields = Value::Object(
        [
            (
                "decimal".into(),
                Value::Decimal(rust_decimal::Decimal::new(123456789, 8)),
            ),
            (
                "uuid".into(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            ("bytes".into(), Value::Bytes(vec![0, 255])),
        ]
        .into_iter()
        .collect(),
    );
    let body = zerompk::to_msgpack_vec(&Value::Object(
        [("nested".into(), Value::Array(vec![fields.clone()]))]
            .into_iter()
            .collect(),
    ))
    .expect("encode native body");
    let output = inject_temporal_columns(&body, 7, 8, 9).expect("audit body");
    let decoded = decode(&output);
    assert_eq!(decoded.get("nested"), Some(&Value::Array(vec![fields])));
    assert_eq!(decoded.get(TS_VALID_FROM), Some(&Value::Integer(8)));
}
