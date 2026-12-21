use super::merge_set_op_rows;
use nodedb_physical::physical_plan::SetOpKind;

fn encode_array(rows: &[serde_json::Value]) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::Value::Array(rows.to_vec())).unwrap()
}

fn x() -> Vec<Vec<String>> {
    vec![vec!["x".to_string()], vec!["x".to_string()]]
}

fn decode(payload: &[u8]) -> String {
    crate::data::executor::response_codec::decode_payload_to_json(payload)
}

#[test]
fn union_all_keeps_every_row_in_branch_order() {
    let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
    let right = encode_array(&[serde_json::json!({"x": 2})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::UnionAll, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":1},{"x":2},{"x":2}]"#);
}

#[test]
fn union_distinct_drops_duplicates() {
    let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
    let right = encode_array(&[serde_json::json!({"x": 2})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::UnionDistinct, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":1},{"x":2}]"#);
}

#[test]
fn intersect_keeps_rows_present_in_every_branch() {
    let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
    let right = encode_array(&[serde_json::json!({"x": 2}), serde_json::json!({"x": 3})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::Intersect, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":2}]"#);
}

#[test]
fn intersect_all_keeps_the_minimum_multiplicity() {
    let left = encode_array(&[
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 2}),
    ]);
    let right = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 1})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::IntersectAll, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":1},{"x":1}]"#);
}

#[test]
fn except_all_keeps_the_count_difference() {
    let left = encode_array(&[
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 1}),
        serde_json::json!({"x": 1}),
    ]);
    let right = encode_array(&[serde_json::json!({"x": 1})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::ExceptAll, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":1},{"x":1}]"#);
}

#[test]
fn except_drops_rows_present_in_later_branches() {
    let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
    let right = encode_array(&[serde_json::json!({"x": 2})]);
    let merged = merge_set_op_rows(&[left, right], SetOpKind::Except, &x()).unwrap();
    assert_eq!(decode(&merged), r#"[{"x":1}]"#);
}

/// A branch payload in no row shape fails the merge in every mode.
#[test]
fn a_scalar_branch_fails_every_merge() {
    let left = encode_array(&[serde_json::json!({"x": 1})]);
    for op in [
        SetOpKind::UnionAll,
        SetOpKind::UnionDistinct,
        SetOpKind::Intersect,
        SetOpKind::Except,
    ] {
        assert!(matches!(
            merge_set_op_rows(&[left.clone(), vec![0x2a]], op, &x()),
            Err(crate::Error::Codec { .. })
        ));
    }
}
