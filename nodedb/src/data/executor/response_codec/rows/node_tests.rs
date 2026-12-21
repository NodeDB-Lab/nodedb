//! Rows shared by the decoder tests.

use nodedb_types::{NdbDateTime, Value};

use crate::data::executor::response_codec::encode_raw_document_rows;

pub(crate) fn object(pairs: Vec<(&str, Value)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

/// A row with native-only types, a nested object, and a plain array
/// field shaped like a native object.
pub(crate) fn typed_row() -> Value {
    object(vec![
        ("price", Value::Decimal("123.45".parse().unwrap())),
        (
            "uid",
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            "seen",
            Value::DateTime(NdbDateTime::from_micros(1_583_402_400_000_000)),
        ),
        (
            "address",
            object(vec![("city", Value::String("Oslo".into()))]),
        ),
        (
            "tags",
            Value::Array(vec![
                Value::Integer(7),
                object(vec![("k", Value::Integer(1))]),
            ]),
        ),
    ])
}

pub(crate) fn native_body() -> Vec<u8> {
    zerompk::to_msgpack_vec(&typed_row()).unwrap()
}

pub(crate) fn plain_body() -> Vec<u8> {
    nodedb_types::value_to_msgpack(&typed_row()).unwrap()
}

pub(crate) fn envelope(body: Vec<u8>) -> Vec<u8> {
    encode_raw_document_rows(&[("0000000a".to_owned(), body)]).unwrap()
}

/// `[7, {"a": [99, 1]}]`: a native object whose field has no valid tag.
pub(crate) fn malformed_native() -> Vec<u8> {
    vec![0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01]
}

/// A flat user row with the columns `id` and `data`, whose `data` is a
/// plain array shaped like a native object.
pub(crate) fn id_data_row() -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Array(vec![object(vec![
        ("id", Value::String("x".into())),
        (
            "data",
            Value::Array(vec![
                Value::Integer(7),
                object(vec![("k", Value::Integer(1))]),
            ]),
        ),
    ])]))
    .unwrap()
}
