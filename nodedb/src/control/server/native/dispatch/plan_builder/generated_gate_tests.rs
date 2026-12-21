use super::*;

/// Every body encoding reports the fields it carries.
#[test]
fn body_has_field_reads_msgpack_and_json() {
    let json = br#"{"id":"a","tax":1}"#;
    assert!(body_has_field(json, "tax"));
    assert!(!body_has_field(json, "price"));

    let msgpack = nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "a", "tax": 1 }))
        .expect("the test body encodes");
    assert!(body_has_field(&msgpack, "tax"));
    assert!(!body_has_field(&msgpack, "price"));

    let native = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(
        [("tax".to_string(), nodedb_types::Value::Null)].into(),
    ))
    .expect("the test body encodes");
    assert!(body_has_field(&native, "tax"));
    assert!(!body_has_field(&native, "price"));
}
