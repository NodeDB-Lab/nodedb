use super::*;

#[test]
fn assign_typed_updates_typed_row_and_json_mirror_while_keeping_decimal_type() {
    let decimal = Value::Decimal("1.50".parse().expect("decimal"));
    let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let mut post = Value::Object(
        [
            ("u".to_string(), uuid.clone()),
            ("d".to_string(), Value::Integer(1)),
        ]
        .into(),
    );
    let mut json = serde_json::Value::from(post.clone());
    let mut baseline = json.clone();

    assign_typed(&mut post, &mut json, &mut baseline, "d", decimal);
    assert_eq!(post.get("u"), Some(&uuid));
    assert!(matches!(post.get("d"), Some(Value::Decimal(d)) if d.to_string() == "1.50"));
    assert_eq!(json["d"], serde_json::json!("1.50"));
    assert_eq!(baseline["d"], serde_json::json!("1.50"));
}

#[test]
fn retain_fields_drops_excluded_keys_from_both_typed_row_and_json_mirror() {
    let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let mut post = Value::Object(
        [
            ("u".to_string(), uuid.clone()),
            ("gone".to_string(), Value::Integer(2)),
        ]
        .into(),
    );
    let mut json = serde_json::Value::from(post.clone());

    retain_fields(&mut post, &mut json, |field| field != "gone");
    assert_eq!(post.get("u"), Some(&uuid));
    assert_eq!(post.get("gone"), None);
    assert!(json.get("u").is_some());
    assert!(json.get("gone").is_none());
}
