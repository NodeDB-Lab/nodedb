use super::*;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

#[test]
fn decode_scanned_value_uses_strict_schema_for_binary_tuple_rows() {
    let schema = StrictSchema {
        columns: vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("age", ColumnType::Int64),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let mut map = std::collections::HashMap::new();
    map.insert("id".into(), Value::String("u1".into()));
    map.insert("name".into(), Value::String("Ada".into()));
    map.insert("age".into(), Value::Integer(42));

    let tuple = strict_format::value_to_binary_tuple(&Value::Object(map), &schema, "docs")
        .expect("encode strict tuple");

    let decoded = decode_scanned_value(&tuple, SparseBodyFormatRef::Strict(&schema))
        .expect("strict tuple must decode");

    assert_eq!(
        decoded,
        Value::Object(
            [
                ("id".to_owned(), Value::String("u1".into())),
                ("name".to_owned(), Value::String("Ada".into())),
                ("age".to_owned(), Value::Integer(42)),
            ]
            .into()
        )
    );
}

/// A vector-primary sidecar must decode to its VALUES, not to tag arrays.
///
/// The sidecar is `zerompk::to_msgpack_vec(&HashMap<String, Value>)` — the
/// tagged form, where `Value::String("alice")` encodes as `[4,"alice"]`.
/// Its outer container is an ordinary MessagePack map, so the document
/// decoder ACCEPTS it and yields the tag arrays verbatim; the assertion on
/// `SparseBodyFormat::Document` below pins that, so the sidecar arm is
/// shown to be doing the work rather than an incidental byte-level
/// coincidence.
#[test]
fn decode_scanned_value_reads_a_vector_sidecar_as_values_not_tag_arrays() {
    let mut map = std::collections::HashMap::new();
    map.insert("id".to_string(), Value::String("r1".into()));
    map.insert("owner".to_string(), Value::String("alice".into()));
    let tagged = zerompk::to_msgpack_vec(&map).expect("encode tagged sidecar");

    let as_document = decode_scanned_value(&tagged, SparseBodyFormatRef::Document)
        .expect("a tagged map is still a valid msgpack map");
    assert_ne!(
        as_document.get("owner").and_then(|v| v.as_str()),
        Some("alice"),
        "decoding a sidecar as a document body must NOT yield the value — if it \
         does, this test no longer proves the format parameter is load-bearing"
    );

    let decoded = decode_scanned_value(&tagged, SparseBodyFormatRef::VectorSidecar)
        .expect("sidecar must decode");
    assert_eq!(
        decoded.get("owner").and_then(|v| v.as_str()),
        Some("alice"),
        "a sidecar payload column must decode to its value: {decoded:?}"
    );
    assert_eq!(
        decoded.get("id").and_then(|v| v.as_str()),
        Some("r1"),
        "the declared primary key must decode to its value: {decoded:?}"
    );
}

/// An unreadable row is an error, never a `Null` document.
///
/// A scan that renders it as `null` puts a row in the result set that no
/// client can distinguish from one whose columns really are null, so the
/// corruption never surfaces anywhere and the row count still looks right.
#[test]
fn an_undecodable_row_is_an_error_not_a_null_row() {
    let mut body =
        nodedb_types::json_to_msgpack(&serde_json::json!({"id": "r1", "n": 7})).expect("encode");
    assert!(
        decode_scanned_value(&body, SparseBodyFormatRef::Document).is_ok(),
        "baseline body must decode"
    );

    body.push(0xC0);
    assert!(
        decode_scanned_value(&body, SparseBodyFormatRef::Document).is_err(),
        "a body with a trailing byte must not decode to Null"
    );
}

/// A native body and a plain body of one row decode alike, each field in its
/// stored type. A malformed native body is an error.
#[test]
fn a_native_and_a_plain_body_decode_to_the_typed_row() {
    let row = Value::Object(
        [
            ("id".to_owned(), Value::String("r1".into())),
            (
                "price".to_owned(),
                Value::Decimal("123.45".parse().unwrap()),
            ),
            (
                "uid".to_owned(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "seen".to_owned(),
                Value::DateTime(nodedb_types::NdbDateTime::from_micros(
                    1_583_402_400_000_000,
                )),
            ),
            (
                "meta".to_owned(),
                Value::Object([("k".to_owned(), Value::Integer(1))].into()),
            ),
            (
                "tags".to_owned(),
                Value::Array(vec![Value::Integer(7), Value::String("x".into())]),
            ),
        ]
        .into(),
    );
    let native = zerompk::to_msgpack_vec(&row).expect("encode native");
    let plain = nodedb_types::value_to_typed_msgpack(&row).expect("encode plain");

    for body in [&native, &plain] {
        assert_eq!(
            decode_scanned_value(body, SparseBodyFormatRef::Document).expect("body decodes"),
            row
        );
    }

    let malformed = [0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    assert!(decode_scanned_value(&malformed, SparseBodyFormatRef::Document).is_err());
}
