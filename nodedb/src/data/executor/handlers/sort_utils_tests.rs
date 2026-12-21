use super::*;

fn row(value: Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        [("key".into(), value)].into_iter().collect(),
    ))
    .expect("native row")
}

#[test]
fn provider_sort_keeps_exact_native_keys_and_null_direction() {
    let low = Value::Decimal("123456789.123456789".parse().expect("decimal"));
    let high = Value::Decimal("123456789.123456790".parse().expect("decimal"));
    let keys = [SortKeySpec::column("key", true)];
    let mut rows = vec![row(high.clone()), row(low.clone())];
    sort_msgpack_rows(&mut rows, &keys, &nodedb_crs::CrsContext::builtin_only()).expect("sort");
    assert_eq!(
        nodedb_types::object_msgpack::decode_object(&rows[0])
            .expect("object")
            .get("key"),
        Some(&low)
    );
    assert_eq!(
        nodedb_types::object_msgpack::decode_object(&rows[1])
            .expect("object")
            .get("key"),
        Some(&high)
    );
    for ascending in [true, false] {
        let key = SortKeySpec::column("key", ascending);
        let expected = key.order_nulls(true, false).expect("null order");
        assert_eq!(
            compare_key_rows(&[Value::Null], std::slice::from_ref(&low), &[key]),
            expected
        );
    }
}

#[test]
fn primitive_provider_comparison_keeps_expression_ordering() {
    let values = [
        Value::String("text".into()),
        Value::Integer(3),
        Value::Array(vec![]),
        Value::Bool(false),
        Value::Bool(true),
        Value::Object(Default::default()),
    ];
    let key = [SortKeySpec::column("key", true)];
    for pair in values.windows(2) {
        assert_eq!(
            compare_key_rows(&pair[..1], &pair[1..], &key),
            std::cmp::Ordering::Less
        );
    }
}
