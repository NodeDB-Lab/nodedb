use super::*;

#[test]
fn payload_atom_matches_follows_sql_3vl() {
    let mut doc = serde_json::Map::new();
    doc.insert("score".into(), serde_json::json!(10));
    doc.insert("null_field".into(), serde_json::Value::Null);
    doc.insert("label".into(), serde_json::json!("alpha"));
    let lookup = |name: &str| doc.get(name);

    // NULL never matches = NULL, IN (..., NULL), or Range.
    assert!(!payload_atom_matches(
        &PayloadAtom::Eq("null_field".into(), Value::Null),
        &lookup
    ));
    assert!(!payload_atom_matches(
        &PayloadAtom::In("null_field".into(), vec![Value::Null, Value::Integer(1)]),
        &lookup
    ));
    assert!(!payload_atom_matches(
        &PayloadAtom::Range {
            field: "null_field".into(),
            low: None,
            low_inclusive: true,
            high: None,
            high_inclusive: true,
        },
        &lookup
    ));
    assert!(!payload_atom_matches(
        &PayloadAtom::Range {
            field: "score".into(),
            low: Some(Value::Null),
            low_inclusive: true,
            high: Some(Value::Integer(20)),
            high_inclusive: true,
        },
        &lookup
    ));

    // Cross-type numeric equality & range work via SQL 3VL.
    assert!(payload_atom_matches(
        &PayloadAtom::Eq("score".into(), Value::Float(10.0)),
        &lookup
    ));
    assert!(payload_atom_matches(
        &PayloadAtom::Range {
            field: "score".into(),
            low: Some(Value::Float(9.5)),
            low_inclusive: false,
            high: Some(Value::Float(10.0)),
            high_inclusive: true,
        },
        &lookup
    ));
    assert!(!payload_atom_matches(
        &PayloadAtom::Range {
            field: "score".into(),
            low: Some(Value::Integer(1)),
            low_inclusive: true,
            high: Some(Value::Integer(10)),
            high_inclusive: false,
        },
        &lookup
    ));
    assert!(payload_atom_matches(
        &PayloadAtom::Range {
            field: "label".into(),
            low: Some(Value::String("a".into())),
            low_inclusive: true,
            high: Some(Value::String("b".into())),
            high_inclusive: false,
        },
        &lookup
    ));
}

#[test]
fn extract_vector_field_handles_arrays_and_vector_strings() {
    let arr_doc = serde_json::json!({"emb": [1, "0.5", -0.25]});
    assert_eq!(
        extract_vector_field(&arr_doc, "emb"),
        Some(vec![1.0, 0.5, -0.25])
    );

    let json_str = serde_json::json!({"emb": "[1, 2.5]"});
    assert_eq!(extract_vector_field(&json_str, "emb"), Some(vec![1.0, 2.5]));

    let array_lit = serde_json::json!({"emb": "  ARRAY[0.1, 0.2]  "});
    assert_eq!(
        extract_vector_field(&array_lit, "emb"),
        Some(vec![0.1, 0.2])
    );

    for bad in [
        serde_json::json!({"emb": "[]"}),
        serde_json::json!({"emb": "not-a-vector"}),
        serde_json::json!({"emb": "[nan, 1]"}),
        serde_json::json!({"emb": ["inf", 1]}),
        serde_json::json!({"emb": []}),
        serde_json::json!({}),
    ] {
        assert_eq!(extract_vector_field(&bad, "emb"), None, "bad={bad}");
    }
}
