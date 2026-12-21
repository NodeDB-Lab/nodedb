use super::{OuterRow, correlation_value, extract_outer_field};
use nodedb_types::Value;

fn flat(body: Vec<u8>) -> OuterRow {
    OuterRow {
        body,
        envelope_id: None,
    }
}

#[test]
fn correlation_reads_whole_native_objects_and_preserves_plain_arrays() {
    let decimal = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let native = zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), decimal.clone())].into_iter().collect(),
    ))
    .expect("native object");
    assert_eq!(
        extract_outer_field(&flat(native), "key").expect("lookup"),
        Some(decimal)
    );
    let plain = nodedb_types::json_to_msgpack(&serde_json::json!({"key": [4, "text"]}))
        .expect("plain object");
    assert_eq!(
        extract_outer_field(&flat(plain), "key").expect("lookup"),
        Some(Value::Array(vec![
            Value::Integer(4),
            Value::String("text".into())
        ]))
    );
    assert!(extract_outer_field(&flat(vec![0x92, 7, 0x81]), "key").is_err());
}

/// A flat row with a column named `data` is never read as an envelope:
/// `data` is a value, and the row's other columns stay reachable.
#[test]
fn a_flat_row_with_a_data_column_stays_whole() {
    let row = Value::Object(
        [
            ("id".to_owned(), Value::String("u1".into())),
            (
                "data".to_owned(),
                Value::Object(
                    [("key".to_owned(), Value::Integer(5))]
                        .into_iter()
                        .collect(),
                ),
            ),
            ("key".to_owned(), Value::Integer(9)),
        ]
        .into_iter()
        .collect(),
    );
    for body in [
        zerompk::to_msgpack_vec(&row).expect("native row"),
        nodedb_types::value_to_msgpack(&row).expect("plain row"),
    ] {
        let outer = flat(body);
        assert_eq!(
            correlation_value(&outer, "key").expect("key"),
            Some(Value::Integer(9))
        );
        assert_eq!(
            extract_outer_field(&outer, "id").expect("id"),
            Some(Value::String("u1".into()))
        );
        assert!(matches!(
            extract_outer_field(&outer, "data").expect("data"),
            Some(Value::Object(_))
        ));
    }
}

/// An envelope body answers its fields, and the storage key answers
/// `id` only when the body has none.
#[test]
fn an_envelope_row_reads_its_body_and_falls_back_to_its_key_for_id() {
    let body = Value::Object(
        [("key".to_owned(), Value::Integer(9_007_199_254_740_993))]
            .into_iter()
            .collect(),
    );
    let outer = OuterRow {
        body: zerompk::to_msgpack_vec(&body).expect("native body"),
        envelope_id: Some("k1".into()),
    };
    assert_eq!(
        correlation_value(&outer, "key").expect("key"),
        Some(Value::Integer(9_007_199_254_740_993))
    );
    assert_eq!(
        extract_outer_field(&outer, "id").expect("id"),
        Some(Value::String("k1".into()))
    );
    assert_eq!(correlation_value(&outer, "absent").expect("absent"), None);
}
