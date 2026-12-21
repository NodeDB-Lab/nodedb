use super::*;

#[test]
fn missing_null_and_literal_strings_never_collide() {
    let k_missing = join_encoded_segments(&[encode_json_cell(None)]);
    let k_null = join_encoded_segments(&[encode_json_cell(Some(&serde_json::Value::Null))]);
    let k_upper = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("NULL")))]);
    let k_lower = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("null")))]);
    let k_nul = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("\0")))]);

    assert_eq!(k_missing, k_null);
    assert_ne!(k_null, k_upper);
    assert_ne!(k_null, k_lower);
    assert_ne!(k_null, k_nul);
    assert_eq!(decode_group_key(&k_missing, 1), vec![None]);
    assert_eq!(decode_group_key(&k_upper, 1), vec![Some("NULL".into())]);
    assert_eq!(decode_group_key(&k_lower, 1), vec![Some("null".into())]);
    assert_eq!(decode_group_key(&k_nul, 1), vec![Some("\0".into())]);
}

#[test]
fn colons_and_backslashes_preserve_column_boundaries() {
    let a = join_encoded_segments(&[
        encode_text_cell("a:b"),
        encode_json_cell(Some(&serde_json::json!("c"))),
    ]);
    let b = join_encoded_segments(&[
        encode_text_cell("a"),
        encode_json_cell(Some(&serde_json::json!("b:c"))),
    ]);
    assert_ne!(a, b);
    assert_eq!(
        decode_group_key(&a, 2),
        vec![Some("a:b".into()), Some("c".into())]
    );
    assert_eq!(
        decode_group_key(&b, 2),
        vec![Some("a".into()), Some("b:c".into())]
    );
}
