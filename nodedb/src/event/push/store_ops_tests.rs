// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_types::Value;

use super::*;
use crate::data::executor::response_codec::encode_raw_document_rows;

fn doc_bytes(pairs: &[(&str, Value)]) -> Vec<u8> {
    let mut map = HashMap::new();
    for (k, v) in pairs {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(map)).expect("encode doc")
}

#[test]
fn decode_scan_rows_handles_multi_chunk_envelopes() {
    let chunk1 = encode_raw_document_rows(&[
        (
            "k1".to_string(),
            doc_bytes(&[
                ("user_id", Value::String("u1".into())),
                ("device_id", Value::String("d1".into())),
                ("fcm_token", Value::String("t1".into())),
            ]),
        ),
        (
            "k2".to_string(),
            doc_bytes(&[
                ("user_id", Value::String("u2".into())),
                ("device_id", Value::String("d2".into())),
                ("fcm_token", Value::String("t2".into())),
            ]),
        ),
    ])
    .expect("chunk1");
    let chunk2 = encode_raw_document_rows(&[(
        "k3".to_string(),
        doc_bytes(&[
            ("user_id", Value::String("u3".into())),
            ("device_id", Value::String("d3".into())),
            ("fcm_token", Value::String("t3".into())),
        ]),
    )])
    .expect("chunk2");

    let mut combined = chunk1;
    combined.extend_from_slice(&chunk2);

    let decoded = decode_scan_rows(&combined);
    assert_eq!(decoded.len(), 3);
    let parsed: Vec<PushDeviceRow> = decoded.iter().filter_map(parse_device_row).collect();
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].device_id, "d1");
    assert_eq!(parsed[1].device_id, "d2");
    assert_eq!(parsed[2].device_id, "d3");
}

#[test]
fn decode_scan_rows_falls_back_when_data_envelope_absent() {
    let flat = doc_bytes(&[
        ("user_id", Value::String("u1".into())),
        ("device_id", Value::String("d1".into())),
        ("fcm_token", Value::String("t1".into())),
    ]);
    let bare = decode_scan_rows(&flat);
    assert_eq!(bare.len(), 1);
    assert_eq!(
        parse_device_row(&bare[0]).map(|d| d.device_id).as_deref(),
        Some("d1")
    );

    let flat_array = zerompk::to_msgpack_vec(&vec![Value::Object(HashMap::from([
        ("outbox_id".to_string(), Value::String("o1".into())),
        ("status".to_string(), Value::String("sent".into())),
    ]))])
    .expect("flat array");
    let rows = decode_scan_rows(&flat_array);
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        &rows[0],
        Value::Object(m) if matches!(m.get("status"), Some(Value::String(s)) if s == "sent")
    ));
    assert!(decode_scan_rows(&[]).is_empty());
}

#[test]
fn decode_scan_rows_preserves_flat_outbox_row_with_data_field() {
    let outbox = zerompk::to_msgpack_vec(&vec![Value::Object(HashMap::from([
        ("outbox_id".to_string(), Value::String("o1".into())),
        (
            "data".to_string(),
            Value::Object(HashMap::from([(
                "k".to_string(),
                Value::String("v".into()),
            )])),
        ),
    ]))])
    .expect("flat outbox array");
    let rows = decode_scan_rows(&outbox);
    assert_eq!(rows.len(), 1);
    let Value::Object(map) = &rows[0] else {
        panic!("expected object");
    };
    assert_eq!(map.get("outbox_id"), Some(&Value::String("o1".into())));
    assert!(map.contains_key("data"));
}

#[test]
fn doc_keys_are_length_prefixed_and_collision_free() {
    assert_ne!(
        device_doc_key("a\u{1}b", "c"),
        device_doc_key("a", "b\u{1}c")
    );
    assert_ne!(device_doc_key("a:b", "c"), device_doc_key("a", "b:c"));
    assert_eq!(device_doc_key("u1", "d1"), "2:u1d1");
    assert_ne!(
        delivery_doc_key("o\u{1}1", "t"),
        delivery_doc_key("o", "1\u{1}t")
    );
}

#[test]
fn build_delivery_status_doc_populates_all_fields() {
    let update = DeliveryStatusUpdate {
        outbox_id: "out-1",
        target_key: "dev-1",
        user_id: Some("u-1"),
        platform: Some("android"),
        status: "sent",
        fcm_message_id: Some("projects/p/messages/9"),
        error_code: None,
        attempts: 2,
    };
    let Value::Object(map) = build_delivery_status_doc(&update, 123_456) else {
        panic!("expected object");
    };
    assert_eq!(map.get("user_id"), Some(&Value::String("u-1".into())));
    assert_eq!(map.get("platform"), Some(&Value::String("android".into())));
    assert_eq!(
        map.get("fcm_message_id"),
        Some(&Value::String("projects/p/messages/9".into()))
    );
    assert_eq!(map.get("attempts"), Some(&Value::Integer(2)));
    assert_eq!(map.get("status"), Some(&Value::String("sent".into())));
    assert_eq!(map.get("updated_at_ms"), Some(&Value::Integer(123_456)));
}
