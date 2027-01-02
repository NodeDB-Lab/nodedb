use super::*;
use crate::engine::sparse::btree_versioned::encode_text;

#[test]
fn msgpack_is_compact() {
    let doc = serde_json::json!({
        "name": "Alice Wonderland",
        "age": 30,
        "tags": ["admin", "user"],
        "active": true
    });

    let json_bytes = serde_json::to_vec(&doc).unwrap();
    let rmpv_val = json_to_msgpack(&doc);
    let mut msgpack_bytes = Vec::new();
    rmpv::encode::write_value(&mut msgpack_bytes, &rmpv_val).unwrap();

    assert!(
        msgpack_bytes.len() < json_bytes.len(),
        "msgpack {} bytes vs json {} bytes",
        msgpack_bytes.len(),
        json_bytes.len()
    );
}

#[test]
fn json_msgpack_roundtrip_preserves_types() {
    let doc = serde_json::json!({
        "string": "hello",
        "int": 42,
        "float": 1.234,
        "bool": true,
        "null": null,
        "array": [1, "two", false],
        "nested": {"a": {"b": 3}}
    });

    let rmpv_val = json_to_msgpack(&doc);
    let recovered = rmpv_to_json(&rmpv_val);

    assert_eq!(recovered["string"], "hello");
    assert_eq!(recovered["int"], 42);
    assert_eq!(recovered["bool"], true);
    assert!(recovered["null"].is_null());
    assert_eq!(recovered["array"][0], 1);
    assert_eq!(recovered["array"][1], "two");
    assert_eq!(recovered["nested"]["a"]["b"], 3);
}

#[test]
fn binary_values_extract_and_render_as_unpadded_base64() {
    let raw = rmpv::Value::Binary(vec![1, 2]);
    assert_eq!(
        encode_index_value(&Value::Bytes(vec![1, 2])),
        Some(encode_text("AQI"))
    );
    assert_eq!(rmpv_to_json(&raw), serde_json::json!("AQI"));
    let full = rmpv::Value::Binary(vec![1, 2, 255]);
    assert_eq!(rmpv_to_json(&full), serde_json::json!("AQL/"));
    assert_eq!(
        encode_index_value(&Value::Bytes(vec![1, 2, 255])),
        Some(encode_text("AQL/"))
    );
}
