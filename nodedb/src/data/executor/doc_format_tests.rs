use super::*;

#[test]
fn json_roundtrip_through_msgpack() {
    let original = serde_json::json!({"name": "alice", "age": 30, "tags": ["ml", "rust"]});
    let json_bytes = serde_json::to_vec(&original).unwrap();

    // Convert JSON → MessagePack.
    let msgpack_bytes = json_to_msgpack_cow(&json_bytes).into_owned();
    assert_ne!(
        json_bytes, msgpack_bytes,
        "should convert to different format"
    );

    // Decode from MessagePack.
    let decoded = decode_document(&msgpack_bytes).unwrap();
    assert_eq!(decoded, original);
}

#[test]
fn json_input_detected_correctly() {
    let json_bytes = b"{\"x\":1}";
    let decoded = decode_document(json_bytes).unwrap();
    assert_eq!(decoded["x"], 1);
}

#[test]
fn msgpack_input_detected_correctly() {
    let value = serde_json::json!({"key": "value"});
    let msgpack = nodedb_types::json_to_msgpack(&value).unwrap();
    let decoded = decode_document(&msgpack).unwrap();
    assert_eq!(decoded["key"], "value");
}

#[test]
fn already_msgpack_unchanged() {
    let value = serde_json::json!({"a": 1});
    let msgpack = nodedb_types::json_to_msgpack(&value).unwrap();
    let result = json_to_msgpack_cow(&msgpack);
    assert_eq!(
        result.as_ref(),
        msgpack.as_slice(),
        "msgpack should pass through unchanged"
    );
}

#[test]
fn noncanonical_msgpack_is_not_rewritten_on_read_path() {
    let mut obj = std::collections::HashMap::new();
    obj.insert(
        "user_id".to_string(),
        nodedb_types::Value::String("u1".into()),
    );
    let tagged = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(obj)).unwrap();

    let result = json_to_msgpack_cow(&tagged);
    assert_eq!(result.as_ref(), tagged.as_slice());
}

/// A native object is already canonical: it is stored as it came, so a
/// Decimal keeps its scale and a UUID, an instant and bytes stay typed,
/// as the durable put path stores them.
#[test]
fn a_native_object_is_stored_as_it_came() {
    let obj: std::collections::HashMap<String, nodedb_types::Value> = [
        (
            "price".to_string(),
            nodedb_types::Value::Decimal("12.50".parse().unwrap()),
        ),
        (
            "uid".to_string(),
            nodedb_types::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            "at".to_string(),
            nodedb_types::Value::DateTime(nodedb_types::NdbDateTime::from_micros(1)),
        ),
        ("blob".to_string(), nodedb_types::Value::Bytes(vec![0, 255])),
    ]
    .into();
    let tagged = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(obj.clone())).unwrap();

    let canonical = canonicalize_document_for_storage(&tagged);
    assert_eq!(canonical, tagged);
    assert_eq!(
        nodedb_types::object_msgpack::decode_object(&canonical).unwrap(),
        nodedb_types::Value::Object(obj)
    );
}

/// The sidecar normalizer must turn tagged values into real values;
/// `json_to_msgpack` alone returns them untouched (tag arrays leaking out).
#[test]
fn a_tagged_sidecar_decodes_to_values_not_tag_arrays() {
    let mut obj = std::collections::HashMap::new();
    obj.insert("id".to_string(), nodedb_types::Value::String("r1".into()));
    obj.insert(
        "owner".to_string(),
        nodedb_types::Value::String("alice".into()),
    );
    let tagged = zerompk::to_msgpack_vec(&obj).unwrap();

    assert_eq!(
        json_to_msgpack_cow(&tagged).as_ref(),
        tagged.as_slice(),
        "the document normalizer must NOT be the thing that fixes this"
    );

    let normalized = vector_sidecar_to_msgpack_cow(&tagged).expect("transcode");
    let doc = decode_document(&normalized).expect("sidecar must decode as msgpack");
    assert_eq!(doc.get("owner").and_then(|v| v.as_str()), Some("alice"));
    assert_eq!(doc.get("id").and_then(|v| v.as_str()), Some("r1"));
}

/// A sidecar field keeps its exact type through the normalizer.
#[test]
fn a_tagged_sidecar_keeps_typed_fields() {
    let price = nodedb_types::Value::Decimal("12.50".parse().expect("decimal"));
    let uid = nodedb_types::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let obj = std::collections::HashMap::from([
        ("price".to_string(), price.clone()),
        ("uid".to_string(), uid.clone()),
    ]);
    let tagged = zerompk::to_msgpack_vec(&obj).expect("sidecar");
    let normalized = vector_sidecar_to_msgpack_cow(&tagged).expect("transcode");
    let nodedb_types::Value::Object(fields) =
        nodedb_types::object_msgpack::decode_object(&normalized).expect("native object")
    else {
        panic!("an object");
    };
    assert_eq!(fields.get("price"), Some(&price));
    assert_eq!(fields.get("uid"), Some(&uid));
}

#[test]
fn a_non_sidecar_body_is_returned_unchanged() {
    let value = serde_json::json!({"a": 1});
    let msgpack = nodedb_types::json_to_msgpack(&value).unwrap();
    assert_eq!(
        vector_sidecar_to_msgpack_cow(&msgpack).expect("pass through"),
        msgpack
    );
    assert!(
        vector_sidecar_to_msgpack_cow(b"")
            .expect("empty")
            .is_empty()
    );
}

#[test]
fn empty_bytes_handled() {
    assert!(decode_document(b"").is_err());
    assert!(decode_document_value(b"").is_err());
    assert!(json_to_msgpack_cow(b"").is_empty());
}

/// A body holds exactly one top-level value. Anything after it means the
/// slot does not hold the document it claims to, so decoding the leading
/// value and dropping the rest would report success on corrupt bytes.
#[test]
fn a_body_with_an_appended_byte_is_rejected() {
    let value = serde_json::json!({"a": 1, "b": "two"});
    let mut msgpack = nodedb_types::json_to_msgpack(&value).unwrap();
    assert!(
        decode_document(&msgpack).is_ok(),
        "baseline body must decode"
    );

    msgpack.push(0xC0);
    assert!(
        decode_document(&msgpack).is_err(),
        "trailing byte must be a decode failure, not a silent prefix decode"
    );
    assert!(decode_document_value(&msgpack).is_err());
}

#[test]
fn two_concatenated_bodies_are_rejected() {
    let first = nodedb_types::json_to_msgpack(&serde_json::json!({"a": 1})).unwrap();
    let second = nodedb_types::json_to_msgpack(&serde_json::json!({"b": 2})).unwrap();
    let mut joined = first.clone();
    joined.extend_from_slice(&second);

    assert!(decode_document(&first).is_ok());
    assert!(
        decode_document(&joined).is_err(),
        "two documents in one slot must not decode as the first"
    );
    assert!(decode_document_value(&joined).is_err());
}

#[test]
fn a_json_body_with_a_stray_suffix_is_rejected() {
    assert!(decode_document(b"{\"x\":1}").is_ok());
    assert!(decode_document(b"{\"x\":1}{\"y\":2}").is_err());
    assert!(decode_document(b"{\"x\":1}x").is_err());
}

#[test]
fn a_native_bytes_field_decodes_as_unpadded_base64() {
    let doc = nodedb_types::Value::Object(std::collections::HashMap::from([
        ("id".to_string(), nodedb_types::Value::String("hit".into())),
        (
            "blob".to_string(),
            nodedb_types::Value::Bytes(vec![1, 2, 255]),
        ),
        ("short".to_string(), nodedb_types::Value::Bytes(vec![1, 2])),
    ]));
    let tagged = zerompk::to_msgpack_vec(&doc).unwrap();
    let decoded = decode_document(&tagged).unwrap();
    assert_eq!(decoded, render_document_json(&tagged).unwrap());
    assert_eq!(decoded["blob"], "AQL/");
    assert_eq!(decoded["short"], "AQI");
}
