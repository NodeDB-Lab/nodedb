use super::*;

const UUID: &str = "550e8400-e29b-41d4-a716-446655440000";

fn decoded(body: &[u8]) -> std::collections::HashMap<String, nodedb_types::Value> {
    match nodedb_types::object_msgpack::decode_object(body).expect("native body decodes") {
        nodedb_types::Value::Object(fields) => fields,
        other => panic!("an object, got {other:?}"),
    }
}

#[test]
fn a_plain_row_stays_a_plain_map() {
    let row = vec![
        ("id".to_string(), SqlValue::String("d1".into())),
        ("n".to_string(), SqlValue::Int(3)),
        ("blob".to_string(), SqlValue::Bytes(vec![1])),
    ];
    assert_eq!(
        document_row_body(&row, "id").expect("encodes"),
        row_to_msgpack(&row).expect("encodes")
    );
}

#[test]
fn a_typed_row_is_a_native_object_keeping_every_type() {
    let at = nodedb_types::NdbDateTime::from_micros(1_704_164_645_000_000);
    let price: rust_decimal::Decimal = "12.50".parse().expect("decimal");
    let row = vec![
        ("id".to_string(), SqlValue::Uuid(UUID.into())),
        ("uid".to_string(), SqlValue::Uuid(UUID.into())),
        ("at".to_string(), SqlValue::Timestamptz(at)),
        ("naive".to_string(), SqlValue::Timestamp(at)),
        ("price".to_string(), SqlValue::Decimal(price)),
        ("blob".to_string(), SqlValue::Bytes(vec![1, 2, 0xff])),
        ("gone".to_string(), SqlValue::Null),
    ];
    let fields = decoded(&document_row_body(&row, "id").expect("encodes"));
    assert_eq!(fields["id"], nodedb_types::Value::String(UUID.into()));
    assert_eq!(fields["uid"], nodedb_types::Value::Uuid(UUID.into()));
    assert_eq!(fields["at"], nodedb_types::Value::DateTime(at));
    assert_eq!(fields["naive"], nodedb_types::Value::NaiveDateTime(at));
    assert_eq!(fields["price"], nodedb_types::Value::Decimal(price));
    assert_eq!(fields["blob"], nodedb_types::Value::Bytes(vec![1, 2, 0xff]));
    assert_eq!(fields["gone"], nodedb_types::Value::Null);
}

#[test]
fn a_typed_identity_alone_keeps_the_plain_map() {
    let row = vec![("id".to_string(), SqlValue::Uuid(UUID.into()))];
    assert_eq!(
        document_row_body(&row, "id").expect("encodes"),
        row_to_msgpack(&row).expect("encodes")
    );
}

#[test]
fn typed_row_keeps_integer_identity_native() {
    let row = vec![
        ("id".to_string(), SqlValue::Int(1)),
        ("uid".to_string(), SqlValue::Uuid(UUID.into())),
    ];
    let fields = decoded(&document_row_body(&row, "id").expect("encodes"));
    assert_eq!(fields["id"], nodedb_types::Value::Integer(1));
    assert_eq!(fields["uid"], nodedb_types::Value::Uuid(UUID.into()));
}
