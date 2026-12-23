use super::decode_staged_spatial_row;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

#[test]
fn staged_native_spatial_object_retains_rich_fields() {
    let value = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let doc = Value::Object([("amount".into(), value)].into_iter().collect());
    let bytes = zerompk::to_msgpack_vec(&doc).expect("native object");
    assert_eq!(
        decode_staged_spatial_row(&bytes, None, None).expect("decode"),
        Some(doc)
    );
    assert!(decode_staged_spatial_row(&[0x92, 255, 0xc0], None, None).is_err());
    let positional =
        zerompk::to_msgpack_vec(&Value::Array(vec![Value::Integer(1)])).expect("array");
    assert!(decode_staged_spatial_row(&positional, None, None).is_err());
}

#[test]
fn staged_strict_tuple_decodes_under_its_schema() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .expect("schema");
    let tuple = nodedb_strict::TupleEncoder::new(&schema)
        .encode(&[Value::String("a".into())])
        .expect("tuple");
    let doc = decode_staged_spatial_row(&tuple, None, Some(&schema))
        .expect("decode")
        .expect("row");
    assert_eq!(doc.get("id"), Some(&Value::String("a".into())));
}
