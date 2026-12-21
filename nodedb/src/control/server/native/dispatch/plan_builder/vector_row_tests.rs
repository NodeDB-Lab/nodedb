use super::*;

fn native_body(fields: &[(&str, Value)]) -> Vec<u8> {
    let map = fields
        .iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect();
    zerompk::to_msgpack_vec(&Value::Object(map)).expect("native body")
}

fn batch_vector(id: &str, metadata: Option<Value>) -> BatchVector {
    BatchVector {
        id: id.into(),
        embedding: vec![0.5],
        metadata,
    }
}

#[test]
fn row_fields_keep_every_type() {
    let price = Value::Decimal("12.50".parse().expect("decimal literal"));
    let uid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let body = native_body(&[("price", price.clone()), ("uid", uid.clone())]);
    let row = row_fields("v1", &body).expect("decode");
    assert_eq!(row.get("price"), Some(&price));
    assert_eq!(row.get("uid"), Some(&uid));
}

#[test]
fn a_plain_map_or_garbage_body_is_refused() {
    let plain = zerompk::to_msgpack_vec(&HashMap::from([("a".to_string(), 1_i64)])).expect("plain");
    assert!(matches!(
        row_fields("v1", &plain),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(matches!(
        row_fields("v1", &[0xc1]),
        Err(crate::Error::BadRequest { .. })
    ));
}

#[test]
fn a_field_on_the_vector_column_is_refused() {
    let row = HashMap::from([("embedding".to_string(), Value::Integer(1))]);
    assert!(matches!(
        refuse_vector_field("v1", &row, "embedding"),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(refuse_vector_field("v1", &row, "body_embedding").is_ok());
}

#[test]
fn a_sidecar_names_the_key_and_keeps_types() {
    let cfg = VectorPrimaryConfig {
        vector_field: "vec".into(),
        ..Default::default()
    };
    let price = Value::Decimal("12.50".parse().expect("decimal literal"));
    let row = HashMap::from([("price".to_string(), price.clone())]);
    let payload = sidecar_payload("v1", &cfg, "id", row).expect("sidecar");
    let decoded: HashMap<String, Value> = zerompk::from_msgpack(&payload).expect("decode");
    assert_eq!(decoded.get("price"), Some(&price));
    assert_eq!(decoded.get("id"), Some(&Value::String("v1".into())));
    let wrong = HashMap::from([("id".to_string(), Value::String("v2".into()))]);
    assert!(sidecar_payload("v1", &cfg, "id", wrong).is_err());
}

#[test]
fn batch_metadata_must_be_an_object() {
    assert!(metadata_fields(&batch_vector("v1", Some(Value::Integer(1)))).is_err());
    assert!(metadata_fields(&batch_vector("v1", None)).is_ok());
}

#[test]
fn a_batch_is_keyed_headless_or_refused() {
    let meta = Some(Value::Object(HashMap::new()));
    assert_eq!(
        batch_is_keyed(&[batch_vector("a", None), batch_vector("b", meta.clone())]).ok(),
        Some(true)
    );
    assert_eq!(
        batch_is_keyed(&[batch_vector("", None), batch_vector("", None)]).ok(),
        Some(false)
    );
    assert!(batch_is_keyed(&[batch_vector("a", None), batch_vector("", None)]).is_err());
    assert!(batch_is_keyed(&[batch_vector("", meta)]).is_err());
}
