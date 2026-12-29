use super::*;

fn native(pairs: Vec<(&str, Value)>) -> Vec<u8> {
    let row = Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect());
    zerompk::to_msgpack_vec(&row).unwrap()
}

/// Numbers compare by value (a native Decimal 5.0 and a plain integer 5),
/// a string stays a string, and map order and encoding do not matter.
#[test]
fn rows_of_one_value_share_an_identity() {
    let five = named_row_identity(&native(vec![
        ("v", Value::Decimal("5.0".parse().unwrap())),
        ("w", Value::Integer(1)),
    ]))
    .unwrap();
    let plain = nodedb_types::ordered_map_to_msgpack(&[
        ("w", &Value::Integer(1)),
        ("v", &Value::Integer(5)),
    ])
    .unwrap();
    assert_eq!(named_row_identity(&plain).unwrap(), five);
    let text = named_row_identity(&native(vec![
        ("v", Value::String("5.0".into())),
        ("w", Value::Integer(1)),
    ]))
    .unwrap();
    assert_ne!(text, five);
}

/// A row a `DISTINCT ON` numbered equals the same row without the number.
#[test]
fn a_working_key_is_no_part_of_the_identity() {
    let ranked = named_row_identity(&native(vec![
        ("v", Value::Integer(5)),
        ("\0\0distinct_on_row", Value::Integer(1)),
    ]))
    .unwrap();
    let plain = named_row_identity(&native(vec![("v", Value::Integer(5))])).unwrap();
    assert_eq!(ranked, plain);
}

#[test]
fn a_non_object_row_is_an_error() {
    assert!(matches!(
        named_row_identity(&[0x2a]),
        Err(crate::Error::Codec { .. })
    ));
}

#[test]
fn stored_null_and_missing_field_share_an_identity() {
    let with_null = named_row_identity(&native(vec![("s", Value::Null)])).unwrap();
    let empty = named_row_identity(&native(vec![])).unwrap();
    assert_eq!(with_null, empty);

    let a_null_b_one =
        named_row_identity(&native(vec![("a", Value::Null), ("b", Value::Integer(1))])).unwrap();
    let only_b_one = named_row_identity(&native(vec![("b", Value::Integer(1))])).unwrap();
    let only_a_one = named_row_identity(&native(vec![("a", Value::Integer(1))])).unwrap();
    assert_eq!(a_null_b_one, only_b_one);
    assert_ne!(a_null_b_one, only_a_one);
}
