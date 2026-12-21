use super::super::node::fixtures::{
    envelope, id_data_row, malformed_native, native_body, plain_body, typed_row,
};
use super::*;
use crate::data::executor::response_codec::encode_binary_rows;

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap()
}

/// A native body renders as `value_to_wire_json` renders its typed value:
/// the same JSON HTTP rows and pgwire composite cells give it.
#[test]
fn a_native_row_renders_as_the_typed_renderer_renders_it() {
    let rendered = json(
        &decode_row_payload_to_json(&envelope(native_body()), RowContext::ScanEnvelope).unwrap(),
    );
    let data = &rendered[0]["data"];
    assert_eq!(data, &value_to_wire_json(&typed_row()));
    assert_eq!(data["price"], "123.45");
    assert_eq!(data["uid"], "550e8400-e29b-41d4-a716-446655440000");
    assert_eq!(data["seen"], "2020-03-05T10:00:00.000000Z");
    assert_eq!(data["address"]["city"], "Oslo");
    assert_eq!(data["tags"], serde_json::json!([7, {"k": 1}]));
    assert_eq!(rendered[0]["id"], "0000000a");

    let flat = json(
        &decode_row_payload_to_json(&encode_binary_rows(&[native_body()]), RowContext::Flat)
            .unwrap(),
    );
    assert_eq!(flat[0], value_to_wire_json(&typed_row()));
    assert_eq!(
        render_native_body_json(&native_body()).unwrap(),
        Some(value_to_wire_json(&typed_row()))
    );
}

/// A plain body keeps its transcoder rendering: a Decimal written plain
/// is its text.
#[test]
fn a_plain_row_renders_unchanged() {
    for context in [RowContext::Flat, RowContext::ScanEnvelope] {
        let plain = envelope(plain_body());
        assert_eq!(
            decode_row_payload_to_json(&plain, context).unwrap(),
            decode_payload_to_json(&plain)
        );
        assert_eq!(
            json(&decode_payload_to_json(&plain))[0]["data"]["price"],
            "123.45"
        );
    }
    assert_eq!(render_native_body_json(&plain_body()).unwrap(), None);
    let text = br#"[{"id":1}]"#;
    assert_eq!(
        decode_row_payload_to_json(text, RowContext::Flat).unwrap(),
        r#"[{"id":1}]"#
    );
}

/// A DECIMAL renders as one JSON string of its exact digits and scale,
/// from a plain row and a native row alike, including digits an f64
/// cannot hold.
#[test]
fn a_decimal_renders_as_its_exact_text_from_either_row() {
    use nodedb_types::Value;

    for text in ["1.50", "12345678901234567.89", "-0.001"] {
        let row = Value::Object([("v".to_owned(), Value::Decimal(text.parse().unwrap()))].into());
        let native = encode_binary_rows(&[zerompk::to_msgpack_vec(&row).unwrap()]);
        let plain = encode_binary_rows(&[nodedb_types::value_to_msgpack(&row).unwrap()]);
        let native = json(&decode_row_payload_to_json(&native, RowContext::Flat).unwrap());
        let plain = json(&decode_row_payload_to_json(&plain, RowContext::Flat).unwrap());
        assert_eq!(native[0]["v"], serde_json::Value::String(text.into()));
        assert_eq!(native, plain, "{text}");
    }
}

/// A user row with the columns `id` and `data` renders unchanged.
#[test]
fn a_flat_id_data_row_renders_unchanged() {
    let payload = id_data_row();
    let rendered = decode_row_payload_to_json(&payload, RowContext::Flat).unwrap();
    assert_eq!(rendered, decode_payload_to_json(&payload));
    assert_eq!(json(&rendered)[0]["data"], serde_json::json!([7, {"k": 1}]));
}

/// An internal consumer reads a native body as the plain body of the same
/// values reads.
#[test]
fn a_native_body_reads_as_its_plain_json() {
    let plain = nodedb_types::json_from_msgpack(&plain_body()).unwrap();
    assert_eq!(decode_body_plain_json(&native_body()).unwrap(), plain);
    assert_eq!(decode_body_plain_json(&plain_body()).unwrap(), plain);
    assert_eq!(plain["price"], "123.45");
    assert!(decode_body_plain_json(&malformed_native()).is_err());
}

#[test]
fn a_malformed_native_row_is_an_error() {
    assert!(matches!(
        decode_row_payload_to_json(&envelope(malformed_native()), RowContext::ScanEnvelope),
        Err(crate::Error::Serialization { .. })
    ));
    assert!(matches!(
        decode_row_payload_to_json(&encode_binary_rows(&[malformed_native()]), RowContext::Flat),
        Err(crate::Error::Serialization { .. })
    ));
    assert!(render_native_body_json(&malformed_native()).is_err());
}
