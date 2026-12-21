use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;

use super::*;
use crate::data::executor::strict_format::value_to_binary_tuple;

fn schema() -> StrictSchema {
    StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String),
        ColumnDef::nullable("name", ColumnType::String),
    ])
    .expect("valid schema")
}

fn tuple() -> Vec<u8> {
    let row = Value::Object(
        [
            ("id".to_string(), Value::String("r1".into())),
            ("name".to_string(), Value::String("alice".into())),
        ]
        .into_iter()
        .collect(),
    );
    value_to_binary_tuple(&row, &schema(), "c").expect("row encodes")
}

#[test]
fn tuple_renders_as_msgpack_map() {
    let image = strict_row_to_msgpack(&tuple(), &schema())
        .expect("tuple decodes")
        .expect("a tuple converts");
    let value = nodedb_types::value_from_msgpack(&image).expect("image is msgpack");
    assert_eq!(
        value
            .as_object()
            .and_then(|o| o.get("name"))
            .and_then(|v| v.as_str()),
        Some("alice")
    );
}

/// A bitemporal tuple's image carries its columns, never the reserved
/// system-time and valid-time slots.
#[test]
fn bitemporal_tuple_image_leaves_out_the_reserved_slots() {
    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("id", ColumnType::String),
        ColumnDef::nullable("name", ColumnType::String),
    ])
    .expect("valid schema");
    let row = Value::Object(
        [
            ("id".to_string(), Value::String("r1".into())),
            ("name".to_string(), Value::String("alice".into())),
        ]
        .into_iter()
        .collect(),
    );
    let stored = crate::data::executor::strict_format::value_to_binary_tuple_bitemporal(
        &row,
        &schema,
        1_700_000_000_000_000_042,
        i64::MIN,
        i64::MAX,
        "c",
    )
    .expect("row encodes");
    let image = strict_row_to_msgpack(&stored, &schema)
        .expect("tuple decodes")
        .expect("a tuple converts");
    let value = nodedb_types::value_from_msgpack(&image).expect("image is msgpack");
    let object = value.as_object().expect("image is an object");
    for reserved in nodedb_types::columnar::BITEMPORAL_RESERVED_COLUMNS {
        assert!(!object.contains_key(reserved), "{reserved} stays out");
    }
    assert_eq!(object.get("name").and_then(|v| v.as_str()), Some("alice"));
}

#[test]
fn stored_msgpack_map_is_its_own_image() {
    let map = nodedb_types::value_to_msgpack(&Value::Object(
        [("id".to_string(), Value::String("r1".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("encode");
    assert_eq!(strict_row_to_msgpack(&map, &schema()), Ok(None));
}

#[test]
fn corrupt_rows_name_their_fault() {
    let schema = schema();
    assert_eq!(
        strict_row_to_msgpack(b"garbage bytes", &schema),
        Err(StrictImageFault::NotATuple)
    );
    // A map header whose body is cut short is no map.
    assert_eq!(
        strict_row_to_msgpack(&[0x81, 0xa2, b'i'], &schema),
        Err(StrictImageFault::NotATuple)
    );
    let mut newer = tuple();
    newer[5..9].copy_from_slice(&(schema.version + 1).to_le_bytes());
    assert_eq!(
        strict_row_to_msgpack(&newer, &schema),
        Err(StrictImageFault::SchemaVersion)
    );
    let full = tuple();
    let truncated = &full[..full.len() - 3];
    assert_eq!(
        strict_row_to_msgpack(truncated, &schema),
        Err(StrictImageFault::Layout)
    );
}
