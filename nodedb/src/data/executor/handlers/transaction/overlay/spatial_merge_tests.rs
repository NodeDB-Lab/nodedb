use super::decode_staged_spatial_row;
use nodedb_types::Value;

#[test]
fn staged_native_spatial_object_retains_rich_fields() {
    let value = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let doc = Value::Object([("amount".into(), value)].into_iter().collect());
    let bytes = zerompk::to_msgpack_vec(&doc).expect("native object");
    assert_eq!(
        decode_staged_spatial_row(&bytes, None).expect("decode"),
        Some(doc)
    );
    assert!(decode_staged_spatial_row(&[0x92, 255, 0xc0], None).is_err());
    let positional =
        zerompk::to_msgpack_vec(&Value::Array(vec![Value::Integer(1)])).expect("array");
    assert!(decode_staged_spatial_row(&positional, None).is_err());
}
