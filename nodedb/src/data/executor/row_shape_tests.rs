use nodedb_columnar::reader::DecodedColumn;
use nodedb_types::columnar::ColumnType;
use nodedb_types::value::Value;
use nodedb_types::{InstantKind, NdbDateTime};

use super::{SparseBodyFormatRef, kv_row_to_doc, msgpack_scan, sparse_row_to_doc};

const MICROS: i64 = 1_583_402_400_000_000;

fn decoded_col_to_value(col: &DecodedColumn, row: usize, ty: &ColumnType) -> Value {
    super::decoded_col_to_value(col, row, ty).expect("decodable cell")
}

/// A time column as the segment reader decodes it: the reader infers the
/// physical kind from the codec, so a time column arrives as `Int64`.
fn time_column() -> DecodedColumn {
    DecodedColumn::Int64 {
        values: vec![MICROS, 0],
        valid: vec![true, false],
    }
}

/// A `TIMESTAMP` column reads back as a naive instant, a `TIMESTAMPTZ`
/// column as a UTC instant, each carrying the stored microseconds,
/// whether the reader decoded the column as `Int64` or as `Timestamp`.
#[test]
fn a_declared_instant_column_reads_back_as_its_instant_variant() {
    let col = time_column();
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::Timestamp),
        Value::NaiveDateTime(NdbDateTime::from_micros(MICROS))
    );
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::Timestamptz),
        Value::DateTime(NdbDateTime::from_micros(MICROS))
    );
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::Timestamp),
        InstantKind::Naive.from_micros(MICROS)
    );
    let typed = DecodedColumn::Timestamp {
        values: vec![MICROS],
        valid: vec![true],
    };
    assert_eq!(
        decoded_col_to_value(&typed, 0, &ColumnType::Timestamptz),
        Value::DateTime(NdbDateTime::from_micros(MICROS))
    );
}

/// A system-time column reads back as the integer stored; a duration column
/// reads back as `Value::Duration`.
#[test]
fn a_non_instant_time_column_reads_back_as_the_integer_stored() {
    let col = time_column();
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::SystemTimestamp),
        Value::Integer(MICROS)
    );
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::Duration),
        Value::Duration(nodedb_types::NdbDuration::from_micros(MICROS))
    );
}

/// The declared type never changes how a non-time column reads, and an
/// invalid or out-of-range row is NULL for every declared type.
#[test]
fn a_null_time_cell_is_null_for_every_declared_type() {
    let col = time_column();
    for ty in [
        ColumnType::Timestamp,
        ColumnType::Timestamptz,
        ColumnType::SystemTimestamp,
    ] {
        assert_eq!(decoded_col_to_value(&col, 1, &ty), Value::Null);
        assert_eq!(decoded_col_to_value(&col, 2, &ty), Value::Null);
    }
    let ints = DecodedColumn::Int64 {
        values: vec![7],
        valid: vec![true],
    };
    assert_eq!(
        decoded_col_to_value(&ints, 0, &ColumnType::Int64),
        Value::Integer(7)
    );
}

/// A 16-byte identifier cell reads as the text its declared type names,
/// as on the live memtable, never as raw bytes.
#[test]
fn an_identifier_cell_reads_back_as_its_declared_text() {
    let uuid = uuid::Uuid::from_u128(0x67e5_5044_10b1_426f_9247_bb68_0e5f_e0c8);
    let col = DecodedColumn::Binary {
        data: uuid.as_bytes().to_vec(),
        offsets: vec![0, 16],
        valid: vec![true],
    };
    assert_eq!(
        decoded_col_to_value(&col, 0, &ColumnType::Uuid),
        Value::Uuid(uuid.to_string())
    );
    // A ULID is 26 Crockford base32 characters.
    assert!(matches!(
        decoded_col_to_value(&col, 0, &ColumnType::Ulid),
        Value::Ulid(ref text) if text.len() == 26
    ));
    assert!(super::decoded_col_to_value(&col, 0, &ColumnType::Vector(2)).is_err());
}

/// A raw (non-msgpack) KV value must be wrapped as a msgpack STRING, not
/// appended verbatim.
///
/// Appending it produced a body a msgpack decoder ACCEPTS and misreads:
/// `b"v1"` starts with `0x76`, a positive fixint, so the value decoded as
/// the integer 118 and the trailing byte was discarded — no error anywhere.
/// This pins the byte-level rule that keeps `RETURNING` and `SELECT` in
/// agreement on the single-`value` KV form, through the Data-Plane entry
/// point rather than only through the shared shaper's own tests.
#[test]
fn a_raw_kv_value_is_wrapped_as_a_string_not_appended_verbatim() {
    let (key, mp) = kv_row_to_doc(b"k1", b"v1").expect("row");
    assert_eq!(key, "k1");

    let doc = crate::data::executor::doc_format::decode_document(&mp)
        .expect("the wrapped row must decode as msgpack");
    assert_eq!(
        doc.get("value").and_then(|v| v.as_str()),
        Some("v1"),
        "the raw value must survive as its text, not as its first byte: {doc:?}"
    );
    assert_eq!(doc.get("key").and_then(|v| v.as_str()), Some("k1"));
}

/// A schemaless body of `fields`, as msgpack.
fn body(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut mp = Vec::new();
    msgpack_scan::write_map_header(&mut mp, fields.len());
    for (name, value) in fields {
        msgpack_scan::write_str(&mut mp, name);
        msgpack_scan::write_str(&mut mp, value);
    }
    mp
}

/// Shape one schemaless row stored under surrogate 7.
fn shaped(
    fields: &[(&str, &str)],
    identity_column: &str,
) -> std::collections::HashMap<String, Value> {
    let key = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(7));
    let (_, mp) = sparse_row_to_doc(
        &key,
        &body(fields),
        SparseBodyFormatRef::Document,
        identity_column,
    )
    .expect("shape a schemaless row");
    let Ok(Value::Object(row)) = nodedb_types::value_from_msgpack(&mp) else {
        panic!("a shaped row decodes as a map");
    };
    row
}

/// A row holding its declared key keeps it and gains no `id`.
#[test]
fn a_row_holding_its_declared_key_gains_no_id() {
    let row = shaped(&[("sku", "p1"), ("name", "pen")], "sku");
    assert_eq!(row.get("sku"), Some(&Value::String("p1".into())));
    assert!(!row.contains_key("id"), "{row:?}");
    assert_eq!(row.len(), 2, "{row:?}");
}

/// A row lacking its identity column gains the identity there, and only
/// there.
#[test]
fn a_row_lacking_its_identity_column_gains_it_there() {
    let row = shaped(&[("name", "pen")], "sku");
    assert_eq!(row.get("sku"), Some(&Value::String("7".into())));
    assert!(!row.contains_key("id"), "{row:?}");

    let row = shaped(&[("name", "pen")], "id");
    assert_eq!(row.get("id"), Some(&Value::String("7".into())));
}

/// A stored `id` stays authoritative under a collection with no declared
/// key.
#[test]
fn a_stored_id_stays_authoritative() {
    let row = shaped(&[("id", "dup"), ("n", "1")], "id");
    assert_eq!(row.get("id"), Some(&Value::String("dup".into())));
}

/// A msgpack-map value keeps its fields and gains `key`.
#[test]
fn a_msgpack_map_kv_value_keeps_its_fields() {
    let mut value = Vec::new();
    msgpack_scan::write_map_header(&mut value, 1);
    msgpack_scan::write_str(&mut value, "n");
    msgpack_scan::write_str(&mut value, "7");

    let (_key, mp) = kv_row_to_doc(b"k1", &value).expect("row");
    let doc = crate::data::executor::doc_format::decode_document(&mp)
        .expect("the injected row must decode as msgpack");
    assert_eq!(doc.get("n").and_then(|v| v.as_str()), Some("7"));
    assert_eq!(doc.get("key").and_then(|v| v.as_str()), Some("k1"));
}
