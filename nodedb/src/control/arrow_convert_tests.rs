use super::*;

#[test]
fn json_to_arrow_roundtrip() {
    let json = r#"[
        {"id": "d1", "data": {"name": "alice", "age": 30}},
        {"id": "d2", "data": {"name": "bob", "age": 25}}
    ]"#;

    let batch = json_rows_to_record_batch(json).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert!(batch.schema().field_with_name("id").is_ok());
    assert!(batch.schema().field_with_name("name").is_ok());
    assert!(batch.schema().field_with_name("age").is_ok());
}

#[test]
fn arrow_sum_works() {
    let json = r#"[
        {"id": "d1", "data": {"price": 10.5}},
        {"id": "d2", "data": {"price": 20.0}},
        {"id": "d3", "data": {"price": 30.0}}
    ]"#;

    let batch = json_rows_to_record_batch(json).unwrap();
    let total = arrow_sum(&batch, "price").unwrap();
    assert!((total - 60.5).abs() < 0.01);
}

#[test]
fn empty_input() {
    assert!(json_rows_to_record_batch("[]").is_none());
    assert!(json_rows_to_record_batch("").is_none());
}

#[test]
fn msgpack_to_arrow_roundtrip() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!([
        {"id": "d1", "data": {"name": "alice", "age": 30}},
        {"id": "d2", "data": {"name": "bob", "age": 25}}
    ]))
    .unwrap();

    let batch = msgpack_rows_to_record_batch(&payload).unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert!(batch.schema().field_with_name("id").is_ok());
    assert!(batch.schema().field_with_name("name").is_ok());
    assert!(batch.schema().field_with_name("age").is_ok());
}
