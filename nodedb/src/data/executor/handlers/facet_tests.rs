use super::*;
use nodedb_types::Value;

fn row() -> Value {
    Value::Object(
        [
            (
                "price".to_string(),
                Value::Decimal("12.50".parse().unwrap()),
            ),
            (
                "uid".to_string(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "seen".to_string(),
                Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                    1_583_402_400_000_000,
                )),
            ),
            (
                "tags".to_string(),
                Value::Array(vec![Value::Integer(7), Value::String("x".into())]),
            ),
            ("gone".to_string(), Value::Null),
        ]
        .into(),
    )
}

/// A native body counts each field under the key its plain form counts
/// under; a null or absent field is not counted.
#[test]
fn a_native_body_counts_as_its_plain_form() {
    let key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(1));
    let native = zerompk::to_msgpack_vec(&row()).unwrap();
    let plain = nodedb_types::value_to_msgpack(&row()).unwrap();
    for field in ["price", "uid", "seen", "tags", "gone", "absent"] {
        assert_eq!(
            facet_value_text(&native, field, &key).unwrap(),
            facet_value_text(&plain, field, &key).unwrap(),
            "field {field}"
        );
    }
    assert_eq!(
        facet_value_text(&native, "price", &key).unwrap().as_deref(),
        Some("12.50")
    );
    assert_eq!(
        facet_value_text(&native, "tags", &key).unwrap().as_deref(),
        Some(r#"[7,"x"]"#)
    );
    assert_eq!(facet_value_text(&native, "gone", &key).unwrap(), None);

    let malformed = [0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    assert!(facet_value_text(&malformed, "a", &key).is_err());
}

#[test]
fn equal_decimal_and_float_values_share_facet_identity() {
    let key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(2));
    let encode = |val: Value| {
        nodedb_types::value_to_msgpack(&Value::Object([("v".to_string(), val)].into())).unwrap()
    };

    for zero in [
        Value::Integer(0),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Decimal("0.00".parse().unwrap()),
        Value::Decimal("-0.00".parse().unwrap()),
    ] {
        let mp = encode(zero.clone());
        let fv = facet_value(&mp, "v", &key).unwrap().unwrap();
        assert_eq!(fv.identity, "0", "{zero:?}");
    }

    let dec_scaled = encode(Value::Decimal("1.50".parse().unwrap()));
    let dec_fv = facet_value(&dec_scaled, "v", &key).unwrap().unwrap();
    assert_eq!(dec_fv.identity, "1.5");
    assert_eq!(dec_fv.rendered, "1.50");

    let float_half = encode(Value::Float(1.5));
    let float_fv = facet_value(&float_half, "v", &key).unwrap().unwrap();
    assert_eq!(float_fv.identity, "1.5");
}
