use super::*;

#[test]
fn an_interval_binds_as_an_exact_duration_and_months_are_refused() {
    let mut payload = Vec::new();
    payload.extend_from_slice(&1_500i64.to_be_bytes());
    payload.extend_from_slice(&1i32.to_be_bytes());
    payload.extend_from_slice(&0i32.to_be_bytes());
    assert_eq!(
        binary_interval(&payload, 0).expect("interval").micros,
        MICROS_PER_DAY + 1_500
    );
    payload[12..].copy_from_slice(&1i32.to_be_bytes());
    let error = binary_interval(&payload, 0).expect_err("months");
    assert!(error.to_string().contains("22008"), "{error}");
    assert_eq!(text_interval("90s", 0).expect("text").micros, 90_000_000);
}

#[test]
fn a_tagged_object_keeps_its_leaf_types() {
    use std::collections::HashMap;
    let object = nodedb_types::Value::Object(HashMap::from([(
        "d".to_string(),
        nodedb_types::Value::Decimal("5".parse().expect("decimal")),
    )]));
    let bytes = zerompk::to_msgpack_vec(&object).expect("encode");
    let nodedb_sql::ParamValue::Object(fields) = binary_tagged(&bytes, 0).expect("tagged") else {
        panic!("an object");
    };
    assert!(
        matches!(&fields[0], (key, nodedb_sql::ParamValue::Decimal(d)) if key == "d" && d.scale() == 0)
    );
    let error = binary_tagged(&bytes[..bytes.len() - 1], 2).expect_err("truncated");
    assert!(error.to_string().contains("22P02"), "{error}");
    assert!(error.to_string().contains("$3"), "{error}");
    assert!(is_tagged_type(&Type::ANY));
    assert!(!is_tagged_type(&Type::JSONB));
}

#[test]
fn jsonb_binds_as_a_typed_object() {
    let mut payload = vec![1u8];
    payload.extend_from_slice(br#"{"d": 12.50, "n": 1}"#);
    let nodedb_sql::ParamValue::Object(fields) = binary_json(&payload, true, 0).expect("jsonb")
    else {
        panic!("an object");
    };
    assert!(
        matches!(&fields[0], (key, nodedb_sql::ParamValue::Decimal(d)) if key == "d" && d.to_string() == "12.50")
    );
    assert!(matches!(&fields[1], (key, nodedb_sql::ParamValue::Int64(1)) if key == "n"));
}
