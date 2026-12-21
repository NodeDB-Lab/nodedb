use super::*;

fn row_with_field(key: &str, val: nodedb_types::Value) -> TriggerBatchRow {
    let mut map = std::collections::HashMap::new();
    map.insert(key.to_string(), val);
    TriggerBatchRow::from_decoded(Some(map), None, "r1".into())
}

#[test]
fn no_when_all_pass() {
    let rows = vec![
        row_with_field("x", nodedb_types::Value::Integer(1)),
        row_with_field("x", nodedb_types::Value::Integer(2)),
    ];
    let mask = filter_batch_by_when(
        &rows,
        "c",
        "INSERT",
        None,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert_eq!(mask, vec![true, true]);
}

#[test]
fn when_true_all_pass() {
    let rows = vec![row_with_field("x", nodedb_types::Value::Integer(1))];
    let mask = filter_batch_by_when(
        &rows,
        "c",
        "INSERT",
        Some("TRUE"),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert_eq!(mask, vec![true]);
}

#[test]
fn when_false_none_pass() {
    let rows = vec![
        row_with_field("x", nodedb_types::Value::Integer(1)),
        row_with_field("x", nodedb_types::Value::Integer(2)),
    ];
    let mask = filter_batch_by_when(
        &rows,
        "c",
        "INSERT",
        Some("FALSE"),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert_eq!(mask, vec![false, false]);
}

#[test]
fn count_passing_works() {
    assert_eq!(count_passing(&[true, false, true, true, false]), 3);
    assert_eq!(count_passing(&[false, false]), 0);
    assert_eq!(count_passing(&[]), 0);
}
