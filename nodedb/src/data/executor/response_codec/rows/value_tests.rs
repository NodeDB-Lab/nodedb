use super::super::node::fixtures::{
    envelope, id_data_row, malformed_native, native_body, object, plain_body, typed_row,
};
use super::*;
use crate::data::executor::response_codec::encode_binary_rows;

#[test]
fn a_native_envelope_decodes_to_its_typed_value() {
    let decoded =
        decode_row_payload_value(&envelope(native_body()), RowContext::ScanEnvelope).unwrap();
    let expected = Value::Array(vec![object(vec![
        ("id", Value::String("0000000a".into())),
        ("data", typed_row()),
    ])]);
    assert_eq!(decoded, expected);
}

#[test]
fn a_native_flat_row_decodes_to_its_typed_value() {
    let payload = encode_binary_rows(&[native_body()]);
    assert_eq!(
        decode_row_payload_value(&payload, RowContext::Flat).unwrap(),
        Value::Array(vec![typed_row()])
    );
    assert_eq!(decode_row_body(&native_body()).unwrap(), typed_row());
}

/// A flat row with columns `id` and `data` is never read as an envelope,
/// even when `data` is an array shaped like a native object, and even
/// when that array is a valid native object.
#[test]
fn a_flat_id_data_row_decodes_unchanged() {
    let payload = id_data_row();
    assert_eq!(
        decode_row_payload_value(&payload, RowContext::Flat).unwrap(),
        decode_payload_value(&payload).unwrap()
    );
    let valid_native = object(vec![
        ("id", Value::String("x".into())),
        (
            "data",
            Value::Array(vec![Value::Integer(7), object(vec![])]),
        ),
    ]);
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![valid_native])).unwrap();
    assert_eq!(
        decode_row_payload_value(&payload, RowContext::Flat).unwrap(),
        decode_payload_value(&payload).unwrap()
    );
}

#[test]
fn a_plain_payload_decodes_unchanged() {
    for context in [RowContext::Flat, RowContext::ScanEnvelope] {
        for plain in [envelope(plain_body()), encode_binary_rows(&[plain_body()])] {
            assert_eq!(
                decode_row_payload_value(&plain, context).unwrap(),
                decode_payload_value(&plain).unwrap()
            );
        }
    }
}

#[test]
fn a_malformed_native_row_is_an_error() {
    for (payload, context) in [
        (envelope(malformed_native()), RowContext::ScanEnvelope),
        (encode_binary_rows(&[malformed_native()]), RowContext::Flat),
        (malformed_native(), RowContext::Flat),
    ] {
        assert!(matches!(
            decode_row_payload_value(&payload, context),
            Err(crate::Error::Serialization { .. })
        ));
    }
    assert!(decode_row_body(&malformed_native()).is_err());
}
