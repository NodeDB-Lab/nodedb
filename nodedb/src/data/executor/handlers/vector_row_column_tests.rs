use super::*;
use std::collections::HashMap;

#[test]
fn the_vector_joins_the_row_under_its_field() {
    let mut fields = HashMap::new();
    fields.insert("owner".to_string(), Value::String("alice".into()));
    let row = nodedb_types::value_to_msgpack(&Value::Object(fields)).expect("encode");
    let out = with_vector_column(&row, "vec", &[1.0, 0.5]).expect("attach");
    let Value::Object(map) = nodedb_types::object_msgpack::decode_object(&out).expect("decode")
    else {
        panic!("row is not a map");
    };
    assert_eq!(map.get("owner"), Some(&Value::String("alice".into())));
    assert_eq!(
        map.get("vec"),
        Some(&Value::Array(vec![Value::Float(1.0), Value::Float(0.5)]))
    );
}

#[test]
fn a_row_that_is_not_a_map_is_an_error() {
    let row = nodedb_types::value_to_msgpack(&Value::Integer(3)).expect("encode");
    assert!(with_vector_column(&row, "vec", &[1.0]).is_err());
}
