use super::*;

#[test]
fn rows_split_into_whole_values() {
    let rows = rmpv::Value::Array(vec![
        rmpv::Value::Map(vec![(rmpv::Value::from("c"), rmpv::Value::from(2))]),
        rmpv::Value::Map(vec![(rmpv::Value::from("c"), rmpv::Value::from(3))]),
    ]);
    let mut payload = Vec::new();
    rmpv::encode::write_value(&mut payload, &rows).expect("encode");
    let split = split_rows("v", &payload).expect("split");
    assert_eq!(split.len(), 2);
    let first = rmpv::decode::read_value(&mut split[0].as_slice()).expect("decode");
    assert_eq!(first, rows.as_array().expect("array")[0]);
    assert!(split_rows("v", &[]).expect("empty").is_empty());
    assert!(split_rows("v", &payload[..payload.len() - 1]).is_err());
}
