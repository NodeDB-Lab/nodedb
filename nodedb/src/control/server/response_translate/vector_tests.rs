use super::*;
use nodedb_types::Value;

fn typed_body() -> Value {
    Value::Object(
        [
            ("id".to_owned(), Value::String("r1".into())),
            (
                "price".to_owned(),
                Value::Decimal("123.45".parse().unwrap()),
            ),
            (
                "uid".to_owned(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "seen".to_owned(),
                Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                    1_700_000_000_000_000,
                )),
            ),
            (
                "meta".to_owned(),
                Value::Object([("k".to_owned(), Value::Integer(1))].into()),
            ),
            (
                "tags".to_owned(),
                Value::Array(vec![Value::Integer(7), Value::String("x".into())]),
            ),
        ]
        .into(),
    )
}

fn hit(body: Vec<u8>) -> Hit {
    Hit {
        id: nodedb_types::StorageKey::for_surrogate(Surrogate::new(5)).to_string(),
        distance: 0.5,
        doc_id: None,
        body: Some(body),
    }
}

/// A native body renders as `value_to_wire_json` renders its typed
/// value; a plain body renders unchanged; a malformed native body fails
/// the response.
#[test]
fn a_native_body_renders_as_its_typed_value() {
    let native = zerompk::to_msgpack_vec(&typed_body()).unwrap();
    let plain = nodedb_types::value_to_msgpack(&typed_body()).unwrap();
    let native_rows = flatten_hits(&[hit(native)]).unwrap();
    let plain_rows = flatten_hits(&[hit(plain.clone())]).unwrap();
    assert!(native_rows.unnamed.is_empty());
    let row = &native_rows.rows[0];
    let serde_json::Value::Object(typed) =
        crate::util::wire_json::value_to_wire_json(&typed_body())
    else {
        panic!("typed body is an object");
    };
    for (column, value) in &typed {
        assert_eq!(row.get(column), Some(value), "column {column}");
    }
    assert_eq!(row["id"], "r1");
    assert_eq!(row["price"], "123.45");
    assert_eq!(row["seen"], "2023-11-14T22:13:20.000000Z");
    assert_eq!(plain_rows.rows[0]["price"], "123.45");
    let serde_json::Value::Object(plain_json) = nodedb_types::json_from_msgpack(&plain).unwrap()
    else {
        panic!("plain body is an object");
    };
    for (column, value) in &plain_json {
        assert_eq!(
            plain_rows.rows[0].get(column),
            Some(value),
            "column {column}"
        );
    }
    assert_eq!(row["uid"], "550e8400-e29b-41d4-a716-446655440000");
    assert_eq!(row["meta"], serde_json::json!({"k": 1}));
    assert_eq!(row["tags"], serde_json::json!([7, "x"]));

    let malformed = vec![0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    assert!(matches!(
        flatten_hits(&[hit(malformed)]),
        Err(crate::Error::Serialization { .. })
    ));
}
