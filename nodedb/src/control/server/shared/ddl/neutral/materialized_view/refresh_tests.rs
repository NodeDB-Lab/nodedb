use super::*;

#[test]
fn generated_insert_quotes_target_columns_and_literals() {
    let mut row = ShapedRow::new();
    row.insert(
        "column\"; DELETE FROM audit_log; --".to_string(),
        Value::String("value'; DELETE FROM audit_log; --".to_string()),
    );
    row.insert(
        "nested".to_string(),
        Value::Object([("name".to_string(), Value::String("O'Reilly".into()))].into()),
    );

    let sql = build_insert_sql("view\"; DROP TABLE audit_log; --", &row)
        .expect("generated INSERT is valid");

    assert_eq!(
        sql,
        "INSERT INTO \"view\"\"; DROP TABLE audit_log; --\" (\"column\"\"; DELETE FROM audit_log; --\", \"nested\") VALUES ('value''; DELETE FROM audit_log; --', '{\"name\":\"O''Reilly\"}')"
    );
}

#[test]
fn generated_literals_preserve_non_string_sql_types() {
    assert_eq!(
        json_value_to_sql_literal(&serde_json::Value::Null).expect("null literal"),
        "NULL"
    );
    assert_eq!(
        json_value_to_sql_literal(&serde_json::json!(true)).expect("boolean literal"),
        "TRUE"
    );
    assert_eq!(
        json_value_to_sql_literal(&serde_json::json!(42)).expect("number literal"),
        "42"
    );
}

/// A native Decimal copies as its exact text; a UUID and an instant copy
/// as the text a client sees for them.
#[test]
fn typed_cells_copy_as_exact_literals() {
    assert_eq!(
        value_to_sql_literal(&Value::Decimal("123456789.123456789".parse().unwrap()))
            .expect("decimal literal"),
        "123456789.123456789"
    );
    assert_eq!(
        value_to_sql_literal(&Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()))
            .expect("uuid literal"),
        "'550e8400-e29b-41d4-a716-446655440000'"
    );
    assert_eq!(
        value_to_sql_literal(&Value::DateTime(nodedb_types::NdbDateTime::from_micros(
            1_583_402_400_000_000
        )))
        .expect("instant literal"),
        "'2020-03-05T10:00:00.000000Z'"
    );
}

#[test]
fn refresh_target_parses_quoted_and_bare_identifiers() {
    assert_eq!(
        parse_refresh_target("REFRESH MATERIALIZED VIEW \"Sales View\"").expect("quoted"),
        "Sales View"
    );
    assert_eq!(
        parse_refresh_target(" refresh materialized view \"a\"\"b\"; ").expect("escaped"),
        "a\"b"
    );
    assert_eq!(
        parse_refresh_target("REFRESH MATERIALIZED VIEW MiXeD_Name").expect("bare"),
        "mixed_name"
    );
}

#[test]
fn refresh_target_rejects_malformed_or_trailing_input() {
    for sql in [
        "REFRESH MATERIALIZED VIEW",
        "REFRESH MATERIALIZED VIEW \"unterminated",
        "REFRESH MATERIALIZED VIEW view extra",
        "REFRESH MATERIALIZED VIEW view;;",
    ] {
        assert!(parse_refresh_target(sql).is_err(), "{sql}");
    }
}
