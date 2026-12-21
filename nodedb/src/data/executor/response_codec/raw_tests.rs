use super::super::encode::{decode_payload_to_json, encode_json_vec_as_msgpack};
use super::*;

#[test]
fn raw_document_rows_roundtrip() {
    let doc1 = serde_json::json!({"name": "alice", "age": 30});
    let doc2 = serde_json::json!({"name": "bob", "age": 25});
    let msgpack1 = nodedb_types::json_to_msgpack(&doc1).unwrap();
    let msgpack2 = nodedb_types::json_to_msgpack(&doc2).unwrap();

    let rows = vec![
        ("doc1".to_string(), msgpack1),
        ("doc2".to_string(), msgpack2),
    ];

    let encoded = encode_raw_document_rows(&rows).unwrap();
    let json = decode_payload_to_json(&encoded);
    let parsed: Vec<serde_json::Value> = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0]["id"], "doc1");
    assert_eq!(parsed[0]["data"]["name"], "alice");
    assert_eq!(parsed[0]["data"]["age"], 30);
    assert_eq!(parsed[1]["id"], "doc2");
    assert_eq!(parsed[1]["data"]["name"], "bob");
}

#[test]
fn raw_document_rows_empty() {
    let rows: Vec<(String, Vec<u8>)> = vec![];
    let encoded = encode_raw_document_rows(&rows).unwrap();
    let json = decode_payload_to_json(&encoded);
    let parsed: Vec<serde_json::Value> = serde_json::from_str(&json).unwrap();
    assert!(parsed.is_empty());
}

#[test]
fn flat_rows_split_whole() {
    let rows = vec![serde_json::json!({"avg_amount": 43.598})];
    let encoded = encode_json_vec_as_msgpack(&rows).unwrap();

    let decoded = scan_rows_in_context(&encoded, RowContext::Flat).unwrap();

    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].0, "");
    let parsed: serde_json::Value =
        serde_json::from_str(&decode_payload_to_json(&decoded[0].1)).unwrap();
    assert_eq!(parsed["avg_amount"], 43.598);
}

/// Envelope arrays back to back split into `(id, data)` pairs.
#[test]
fn envelope_rows_split_into_id_and_body() {
    let wrapped_doc = serde_json::json!({"name": "alice"});
    let mut combined = encode_raw_document_rows(&[(
        "doc1".to_string(),
        nodedb_types::json_to_msgpack(&wrapped_doc).unwrap(),
    )])
    .unwrap();
    combined.extend(
        encode_raw_document_rows(&[(
            "doc2".to_string(),
            nodedb_types::json_to_msgpack(&serde_json::json!({"name": "bob"})).unwrap(),
        )])
        .unwrap(),
    );

    let decoded = scan_rows_in_context(&combined, RowContext::ScanEnvelope).unwrap();

    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].0, "doc1");
    assert_eq!(decode_payload_to_json(&decoded[0].1), r#"{"name":"alice"}"#);
    assert_eq!(decoded[1].0, "doc2");
    // An envelope payload read flat stays whole.
    let flat = scan_rows_in_context(&combined, RowContext::Flat).unwrap();
    assert_eq!(flat[0].0, "");
    let whole: serde_json::Value =
        serde_json::from_str(&decode_payload_to_json(&flat[0].1)).unwrap();
    assert_eq!(whole["id"], "doc1");
}

/// A flat payload is never unwrapped, even a row whose columns are `id`
/// and `data`; an envelope payload yields each `data` body, plain or
/// native, byte for byte. A bare native point-read row is one row.
#[test]
fn rows_flatten_under_the_stated_context() {
    use nodedb_types::Value;

    let flat_row = nodedb_types::value_to_msgpack(&Value::Object(
        [
            ("id".to_string(), Value::String("x".into())),
            (
                "data".to_string(),
                Value::Object([("k".to_string(), Value::Integer(1))].into()),
            ),
        ]
        .into(),
    ))
    .unwrap();
    let flat = encode_binary_rows(std::slice::from_ref(&flat_row));
    assert_eq!(
        flatten_rows_in_context(&flat, RowContext::Flat).unwrap(),
        flat
    );

    let body = Value::Object([("k".to_string(), Value::Decimal("1.5".parse().unwrap()))].into());
    let native = zerompk::to_msgpack_vec(&body).unwrap();
    let envelopes = encode_raw_document_rows(&[("0000000a".into(), native.clone())]).unwrap();
    assert_eq!(
        flatten_rows_in_context(&envelopes, RowContext::ScanEnvelope).unwrap(),
        encode_binary_rows(std::slice::from_ref(&native))
    );
    assert_eq!(
        flatten_rows_in_context(&native, RowContext::Flat).unwrap(),
        encode_binary_rows(std::slice::from_ref(&native))
    );
    assert!(matches!(
        flatten_rows_in_context(&[0x2a], RowContext::Flat),
        Err(crate::Error::Codec { .. })
    ));
}
