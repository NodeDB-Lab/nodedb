use super::*;

#[test]
fn native_returning_attaches_identity_without_losing_source_fields() {
    let decimal = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let value = Value::Object(
        [
            ("decimal".into(), decimal.clone()),
            ("uuid".into(), uuid.clone()),
            (
                "nested".into(),
                Value::Array(vec![Value::Bytes(vec![0, 255])]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    let bytes = zerompk::to_msgpack_vec(&value).expect("native body");
    let identity = RowIdentity::from_user_key("declared-key");
    let row = from_stored(&bytes, &identity, None, "sku").expect("returning native");
    let fields = row.as_object().expect("object");
    assert_eq!(
        fields.get("sku"),
        Some(&Value::String("declared-key".into()))
    );
    assert!(!fields.contains_key("id"));
    for (name, value) in value.as_object().expect("source") {
        assert_eq!(fields.get(name), Some(value));
    }
    let json = from_stored_json(&bytes, &identity, None, "sku").expect("returning public");
    assert!(json.is_object());
    assert_eq!(json["sku"], "declared-key");
    assert_eq!(json["uuid"], "550e8400-e29b-41d4-a716-446655440000");
}

#[test]
fn native_returning_preserves_the_stored_declared_key() {
    let value = Value::Object(
        [("sku".into(), Value::String("stored-key".into()))]
            .into_iter()
            .collect(),
    );
    let bytes = zerompk::to_msgpack_vec(&value).expect("native body");
    let identity = RowIdentity::from_user_key("surrogate");
    assert_eq!(
        from_stored(&bytes, &identity, None, "sku").expect("native returning"),
        value
    );
}
