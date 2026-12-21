use super::*;
use serde_json::json;

#[test]
fn identical_objects_no_diffs() {
    let v = json!({"title": "Hello", "count": 42});
    let diffs = compute_field_diffs(&v, &v);
    assert!(diffs.is_empty());
}

#[test]
fn scalar_field_modified() {
    let old = json!({"title": "Draft", "count": 1});
    let new = json!({"title": "Final", "count": 1});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "title");
    assert_eq!(diffs[0].op, DiffOp::Modified);
    assert_eq!(diffs[0].old_value, Some(json!("Draft")));
    assert_eq!(diffs[0].new_value, Some(json!("Final")));
}

#[test]
fn field_added_and_removed() {
    let old = json!({"a": 1, "b": 2});
    let new = json!({"a": 1, "c": 3});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 2);

    let removed = diffs.iter().find(|d| d.op == DiffOp::Removed).unwrap();
    assert_eq!(removed.field, "b");

    let added = diffs.iter().find(|d| d.op == DiffOp::Added).unwrap();
    assert_eq!(added.field, "c");
}

#[test]
fn nested_object_diff() {
    let old = json!({"meta": {"author": "Alice", "draft": true}});
    let new = json!({"meta": {"author": "Bob", "draft": true}});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "meta.author");
}

#[test]
fn array_element_modified() {
    let old = json!({"blocks": [{"type": "h1", "text": "Old"}, {"type": "p", "text": "Same"}]});
    let new = json!({"blocks": [{"type": "h1", "text": "New"}, {"type": "p", "text": "Same"}]});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "blocks[0].text");
}

#[test]
fn array_element_inserted() {
    let old = json!({"items": [1, 2]});
    let new = json!({"items": [1, 2, 3]});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "items[2]");
    assert_eq!(diffs[0].op, DiffOp::ArrayInsert);
}

#[test]
fn array_element_removed() {
    let old = json!({"items": [1, 2, 3]});
    let new = json!({"items": [1, 2]});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "items[2]");
    assert_eq!(diffs[0].op, DiffOp::ArrayRemove);
}

#[test]
fn deep_nested_block_change() {
    let old = json!({
        "blocks": [
            {"id": "blk-1", "type": "heading", "content": "Intro"},
            {"id": "blk-2", "type": "list", "children": [
                {"id": "blk-3", "content": "Item A"},
                {"id": "blk-4", "content": "Item B"}
            ]}
        ]
    });
    let new = json!({
        "blocks": [
            {"id": "blk-1", "type": "heading", "content": "Introduction"},
            {"id": "blk-2", "type": "list", "children": [
                {"id": "blk-3", "content": "Item A"},
                {"id": "blk-4", "content": "Item C"}
            ]}
        ]
    });
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 2);
    assert!(diffs.iter().any(|d| d.field == "blocks[0].content"));
    assert!(
        diffs
            .iter()
            .any(|d| d.field == "blocks[1].children[1].content")
    );
}

#[test]
fn insert_only_no_old_value() {
    let old = json!(null);
    let new = json!({"title": "New Doc"});
    let diffs = compute_field_diffs(&old, &new);
    // Type mismatch (null vs object) — whole thing is a modify at root.
    assert_eq!(diffs.len(), 0); // Root-level diff with empty prefix is skipped.
}

#[test]
fn field_diff_serialization() {
    let diff = FieldDiff {
        field: "title".into(),
        op: DiffOp::Modified,
        old_value: Some(json!("Draft")),
        new_value: Some(json!("Final")),
    };
    let json = serde_json::to_string(&diff).unwrap();
    assert!(json.contains("\"modified\""));
    let parsed: FieldDiff = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.field, "title");
}

#[test]
fn text_insert_detected() {
    let old = json!({"content": "Hello"});
    let new = json!({"content": "Hello World"});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "content");
    assert_eq!(diffs[0].op, DiffOp::TextInsert);
    // old_value = position (5), new_value = inserted text
    assert_eq!(diffs[0].old_value, Some(json!(5)));
    assert_eq!(diffs[0].new_value, Some(json!(" World")));
}

#[test]
fn text_delete_detected() {
    let old = json!({"content": "Hello World"});
    let new = json!({"content": "Hello"});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].field, "content");
    assert_eq!(diffs[0].op, DiffOp::TextDelete);
    // old_value = deleted text, new_value = position (5)
    assert_eq!(diffs[0].old_value, Some(json!(" World")));
    assert_eq!(diffs[0].new_value, Some(json!(5)));
}

#[test]
fn text_replacement_falls_back_to_modified() {
    let old = json!({"content": "Hello World"});
    let new = json!({"content": "Hello Earth"});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs.len(), 1);
    assert_eq!(diffs[0].op, DiffOp::Modified);
}

#[test]
fn text_insert_at_beginning() {
    let old = json!({"title": "World"});
    let new = json!({"title": "Hello World"});
    let diffs = compute_field_diffs(&old, &new);
    assert_eq!(diffs[0].op, DiffOp::TextInsert);
    assert_eq!(diffs[0].old_value, Some(json!(0))); // Position 0.
    assert_eq!(diffs[0].new_value, Some(json!("Hello ")));
}
