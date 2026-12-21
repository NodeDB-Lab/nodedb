use std::collections::HashMap;

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::Value;

use super::apply_on_conflict_updates;

fn obj(fields: &[(&str, i64)]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), Value::Integer(*v)))
            .collect(),
    )
}

fn literal(v: Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(&v).expect("encode literal"))
}

#[test]
fn literal_assignment_overlays_the_existing_row() {
    let updates = vec![("n".to_string(), literal(Value::Integer(2)))];
    let merged = apply_on_conflict_updates(
        obj(&[("n", 1), ("m", 9)]),
        &obj(&[]),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    assert_eq!(merged, obj(&[("n", 2), ("m", 9)]));
}

#[test]
fn non_object_existing_row_is_refused_not_merged_onto_a_blank_row() {
    let updates = vec![("n".to_string(), literal(Value::Integer(2)))];
    let err = apply_on_conflict_updates(
        Value::Integer(118),
        &obj(&[]),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("a scalar existing row must be refused");
    assert!(
        matches!(err, crate::Error::Serialization { .. }),
        "got {err:?}"
    );
    assert!(err.to_string().contains("existing row is int"), "{err}");
}

#[test]
fn non_object_excluded_row_is_refused() {
    let updates = vec![("n".to_string(), literal(Value::Integer(2)))];
    let err = apply_on_conflict_updates(
        obj(&[]),
        &Value::String("x".into()),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("a scalar EXCLUDED row must be refused");
    assert!(err.to_string().contains("EXCLUDED row is string"), "{err}");
}

#[test]
fn undecodable_literal_fails_the_statement() {
    // fixmap header claiming one entry, then nothing.
    let updates = vec![("n".to_string(), UpdateValue::Literal(vec![0x81]))];
    let err = apply_on_conflict_updates(
        obj(&[("n", 1)]),
        &obj(&[]),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect_err("a truncated literal must not be skipped");
    assert!(
        matches!(err, crate::Error::Serialization { .. }),
        "got {err:?}"
    );
}

#[test]
fn assignments_see_the_pre_update_snapshot() {
    let mut fields: HashMap<String, Value> = HashMap::new();
    fields.insert("a".into(), Value::Integer(1));
    let updates = vec![
        ("a".to_string(), literal(Value::Integer(5))),
        ("b".to_string(), literal(Value::Integer(6))),
    ];
    let merged = apply_on_conflict_updates(
        Value::Object(fields),
        &obj(&[]),
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("merge");
    assert_eq!(merged, obj(&[("a", 5), ("b", 6)]));
}
