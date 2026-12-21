use super::*;
use nodedb_types::Value;

#[test]
fn native_provider_projection_preserves_types_and_qualified_names() {
    let value = Value::Bytes(vec![0, 255]);
    let row = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("a.payload".into(), value.clone()),
            ("a.other".into(), Value::Integer(3)),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    let projected = project_row_by_names(&row, &["payload".into()]).expect("project");
    let doc = nodedb_types::object_msgpack::decode_object(&projected).expect("object");
    assert_eq!(doc.get("a.payload"), Some(&value));
    assert!(doc.get("a.other").is_none());
    let payload = encode_binary_rows(std::slice::from_ref(&row));
    assert_eq!(decode_flat_row_array(&payload).expect("rows"), vec![row]);
}

#[test]
fn distinct_keys_match_plain_and_native_shapes_without_losing_rich_types() {
    let plain = nodedb_types::json_to_msgpack(&serde_json::json!({"a.key": 42, "other": 1}))
        .expect("plain row");
    let native = zerompk::to_msgpack_vec(&Value::Object(
        [
            ("a.key".into(), Value::Integer(42)),
            ("other".into(), Value::Integer(2)),
        ]
        .into_iter()
        .collect(),
    ))
    .expect("native row");
    let projection = ["key".into()];
    assert_eq!(
        distinct_row_key(&plain, &projection).expect("plain key"),
        distinct_row_key(&native, &projection).expect("native key")
    );
    let uuid = zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), Value::Uuid("uuid".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("uuid row");
    let text = zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), Value::String("uuid".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("text row");
    assert_ne!(
        distinct_row_key(&uuid, &[]).expect("uuid key"),
        distinct_row_key(&text, &[]).expect("text key")
    );
}

#[test]
fn provider_rows_reject_truncation_and_nonobjects() {
    for payload in [&[0x91][..], &[0x91, 1][..], &[0x90, 0xc0][..]] {
        assert!(decode_flat_row_array(payload).is_err());
    }
}
