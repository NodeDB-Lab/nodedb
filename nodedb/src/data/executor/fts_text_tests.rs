use super::*;

fn fields(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn only_declared_top_level_strings_are_collected_in_field_order() {
    let doc = serde_json::json!({
        "title": "Rust",
        "body": "fearless",
        "n": 3,
        "nested": {"inner": "skip"},
    });
    let text = extract_fts_fields(&doc, &fields(&["body", "n", "nested", "title"]));
    assert_eq!(
        text.fields(),
        &[
            ("body".to_string(), "fearless".to_string()),
            ("title".to_string(), "Rust".to_string()),
        ]
    );
    assert_eq!(text.whole(), "fearless Rust");
}

#[test]
fn an_undeclared_string_field_is_dropped() {
    let doc = serde_json::json!({"title": "Rust", "body": "fearless"});
    let text = extract_fts_fields(&doc, &fields(&["title"]));
    assert_eq!(text.fields(), &[("title".to_string(), "Rust".to_string())]);
    assert_eq!(text.whole(), "Rust");
}

#[test]
fn an_empty_field_list_yields_empty_text() {
    let doc = serde_json::json!({"title": "Rust", "body": "fearless"});
    let text = extract_fts_fields(&doc, &[]);
    assert!(text.fields().is_empty());
    assert!(text.whole().is_empty());
}

#[test]
fn a_non_object_has_no_text() {
    let declared = fields(&["title"]);
    assert!(extract_fts_fields(&serde_json::json!("plain"), &declared).is_empty());
    assert!(
        extract_fts_fields(&serde_json::json!(null), &declared)
            .fields()
            .is_empty()
    );
}

#[test]
fn declared_pairs_keeps_only_declared_fields() {
    let pairs = vec![
        ("title".to_string(), "Rust".to_string()),
        ("body".to_string(), "fearless".to_string()),
    ];
    let text = declared_pairs(&pairs, &fields(&["body"]));
    assert_eq!(
        text.fields(),
        &[("body".to_string(), "fearless".to_string())]
    );
    assert!(declared_pairs(&pairs, &[]).fields().is_empty());
}
