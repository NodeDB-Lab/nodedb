use super::*;

#[test]
fn an_all_versions_row_carries_its_system_millisecond() {
    let row = nodedb_types::value_to_msgpack(&Value::Object(
        [("id".to_string(), Value::String("k".into()))]
            .into_iter()
            .collect(),
    ))
    .expect("encode row");
    let stamped = with_ts_system(&row, 42 * 1_000_000 + 7).expect("stamp");
    let Value::Object(fields) = nodedb_types::value_from_msgpack(&stamped).expect("decode") else {
        panic!("an object row stays an object");
    };
    assert_eq!(fields.get(TS_SYSTEM_COLUMN), Some(&Value::Integer(42)));
    assert_eq!(fields.get("id"), Some(&Value::String("k".into())));
}
