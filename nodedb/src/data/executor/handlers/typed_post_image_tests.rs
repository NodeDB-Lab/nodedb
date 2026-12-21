use super::*;

#[test]
fn an_untouched_typed_field_keeps_its_type_and_a_changed_one_follows_json() {
    let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let mut post = Value::Object(
        [
            ("u".to_string(), uuid.clone()),
            ("n".to_string(), Value::Integer(1)),
            ("gone".to_string(), Value::Integer(2)),
        ]
        .into(),
    );
    let baseline = serde_json::json!({
        "u": "550e8400-e29b-41d4-a716-446655440000",
        "n": 1,
        "gone": 2,
    });
    let json = serde_json::json!({
        "u": "550e8400-e29b-41d4-a716-446655440000",
        "n": 5,
        "added": true,
    });
    reconcile_post_image(&mut post, &baseline, &json);
    assert_eq!(post.get("u"), Some(&uuid));
    assert_eq!(post.get("n"), Some(&Value::Integer(5)));
    assert_eq!(post.get("added"), Some(&Value::Bool(true)));
    assert_eq!(post.get("gone"), None);
}

#[test]
fn an_assigned_decimal_stays_typed_through_the_json_passes() {
    let decimal = Value::Decimal("1.50".parse().expect("decimal"));
    let mut post = Value::Object([("d".to_string(), Value::Integer(1))].into());
    let mut json = serde_json::Value::from(post.clone());
    let mut baseline = json.clone();
    assign_typed(&mut post, &mut json, &mut baseline, "d", decimal.clone());
    finish_post_image(&mut post, &baseline, &json, &[]).expect("finish");
    assert!(matches!(post.get("d"), Some(Value::Decimal(d)) if d.to_string() == "1.50"));
}
