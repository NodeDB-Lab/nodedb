use super::*;

fn row(id: Value, name: &str) -> Vec<u8> {
    let mut obj = std::collections::HashMap::new();
    obj.insert("id".to_string(), id);
    obj.insert("name".to_string(), Value::String(name.into()));
    nodedb_types::value_to_msgpack(&Value::Object(obj)).expect("encode row")
}

fn name_of(source: &JoinSource, key: serde_json::Value) -> Option<String> {
    source
        .probe(Some(&Value::from(key)))
        .expect("one source row at most")
        .and_then(|row| row.doc.get("name"))
        .and_then(nodedb_types::Value::as_str)
        .map(str::to_owned)
}

#[test]
fn keys_match_by_where_equality() {
    let rows = vec![
        row(Value::String("k1".into()), "text"),
        row(Value::Integer(2), "two"),
        row(Value::String("3.0".into()), "three"),
    ];
    let source = JoinSource::build("MERGE", "src", "id", &rows).expect("build source");
    assert_eq!(
        name_of(&source, serde_json::json!("k1")).as_deref(),
        Some("text")
    );
    // `2 = 2.0` holds in a WHERE, while `2 = '2'` does not (#785).
    assert_eq!(name_of(&source, serde_json::json!("2")), None);
    assert_eq!(
        name_of(&source, serde_json::json!(2.0)).as_deref(),
        Some("two")
    );
    // `'3.0' = 3` does not match across text and number (#785).
    assert_eq!(name_of(&source, serde_json::json!(3)), None);
    // `'3.0' = '3'` compares text, which differs, as in a WHERE.
    assert_eq!(name_of(&source, serde_json::json!("3")), None);
    assert_eq!(name_of(&source, serde_json::json!("k2")), None);
}

#[test]
fn a_null_key_joins_nothing_but_stays_a_source_row() {
    let rows = vec![row(Value::Null, "orphan")];
    let source = JoinSource::build("MERGE", "src", "id", &rows).expect("build source");
    assert!(source.probe(Some(&Value::Null)).expect("probe").is_none());
    assert!(source.probe(None).expect("probe").is_none());
    assert_eq!(
        source.rows().len(),
        1,
        "a NULL-key row is still a source row"
    );
}

#[test]
fn equal_keys_of_different_types_are_duplicates() {
    let rows = vec![
        row(Value::Integer(1), "int"),
        row(Value::Float(1.0), "float"),
    ];
    for statement in ["MERGE", "UPDATE ... FROM"] {
        match JoinSource::build(statement, "src", "id", &rows) {
            Err(crate::Error::BadRequest { detail }) => {
                assert!(detail.starts_with(statement), "{detail}");
                assert!(detail.contains("'src'"), "{detail}");
            }
            Err(other) => panic!("expected a duplicate-key error, got {other:?}"),
            Ok(_) => panic!("expected a duplicate-key error, got a source"),
        }
    }
}

/// `5` equals both `5.0` and `5.00` (Decimal); numeric text is distinct (#785).
#[test]
fn a_target_key_two_source_rows_equal_is_an_error() {
    let rows = vec![
        row(Value::String("5".into()), "five"),
        row(Value::String("5.0".into()), "five point oh"),
    ];
    let source = JoinSource::build("MERGE", "src", "id", &rows).expect("build source");
    assert!(
        source
            .probe(Some(&Value::Integer(5)))
            .expect("probe")
            .is_none()
    );
    assert_eq!(
        source
            .probe(Some(&Value::String("5".into())))
            .expect("probe")
            .map(|row| row.index),
        Some(0)
    );
}

#[test]
fn an_undecodable_row_is_an_error() {
    let rows = vec![vec![0xc1]];
    assert!(JoinSource::build("UPDATE ... FROM", "src", "id", &rows).is_err());
}
