use super::*;

#[test]
fn evaluated_and_spilled_keys_retain_native_values() {
    let values = vec![
        Value::Decimal("123456789.123456789".parse().expect("decimal")),
        Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        Value::Bytes(vec![0, 255]),
        Value::Array(vec![Value::Decimal(Decimal::MAX)]),
    ];
    let fields = values
        .iter()
        .enumerate()
        .map(|(index, value)| (format!("key{index}"), value.clone()))
        .collect();
    let doc = zerompk::to_msgpack_vec(&Value::Object(fields)).expect("native document");
    let keys = (0..values.len())
        .map(|index| SortKeySpec::column(format!("key{index}"), true))
        .collect::<Vec<_>>();
    let evaluated = eval_sort_values(&doc, &keys, &nodedb_crs::CrsContext::builtin_only())
        .expect("native keys");
    assert_eq!(evaluated, values);
    let encoded = encode_sort_values(&evaluated).expect("encode keys");
    assert_eq!(decode_sort_values(&encoded).expect("decode keys"), values);
}

#[test]
fn malformed_spill_keys_return_storage_error() {
    assert!(decode_sort_values(&[]).is_err());
    assert!(decode_sort_values(&[0x91]).is_err());
}
