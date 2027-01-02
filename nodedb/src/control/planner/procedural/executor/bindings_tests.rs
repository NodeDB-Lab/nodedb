use super::*;

#[test]
fn scanner_preserves_unicode_and_replaces_unquoted_references() {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(42));
    let bindings = RowBindings::after_insert("orders", row);
    assert_eq!(
        bindings.substitute("SELECT 'ﬀﬀ雪', NEW.id, new.ID"),
        "SELECT 'ﬀﬀ雪', 42, 42"
    );
}

#[test]
fn scanner_leaves_literals_identifiers_and_comments_opaque() {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(7));
    let bindings = RowBindings::after_insert("orders", row);
    let sql = "SELECT 'NEW.id '' TG_OP', \"NEW.id\", $$NEW.id TG_OP$$, $tag$NEW.id TG_OP$tag$, NEW.id -- NEW.id TG_OP\n/* outer NEW.id /* inner TG_OP */ NEW.id */ TG_OP";
    assert_eq!(
        bindings.substitute(sql),
        "SELECT 'NEW.id '' TG_OP', \"NEW.id\", $$NEW.id TG_OP$$, $tag$NEW.id TG_OP$tag$, 7 -- NEW.id TG_OP\n/* outer NEW.id /* inner TG_OP */ NEW.id */ 'INSERT'"
    );
}

#[test]
fn scanner_enforces_boundaries_case_and_spaced_references() {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::Integer(9));
    let bindings = RowBindings::after_insert("orders", row).with_variable("loop_var", "17");
    assert_eq!(
        bindings.substitute("NEW . id, old.id, XNEW.id, NEW.identifier, LOOP_VAR, loop_var_suffix"),
        "9, old.id, XNEW.id, NEW.identifier, 17, loop_var_suffix"
    );
}

#[test]
fn row_field_resolution_is_exact_first_and_folded_deterministic() {
    let row = HashMap::from([
        ("id".to_string(), Value::Integer(1)),
        ("ID".to_string(), Value::Integer(2)),
        ("É".to_string(), Value::Integer(3)),
    ]);
    let bindings = RowBindings::after_insert("orders", row);
    assert_eq!(
        bindings.substitute("NEW.id, NEW.ID, NEW.Id, NEW.é"),
        "1, 2, 2, 3"
    );
}

#[test]
fn scanner_escapes_tg_values_and_never_rescans_replacements() {
    let bindings = RowBindings::statement("o'reilly", "INSERT").with_variable("value", "TG_OP");
    assert_eq!(
        bindings.substitute("TG_TABLE_NAME, value, TG_OP"),
        "'o''reilly', TG_OP, 'INSERT'"
    );
}

#[test]
fn variable_names_are_case_normalized_deterministically() {
    let params = HashMap::from([
        ("i".to_string(), "parameter".to_string()),
        ("ID".to_string(), "upper".to_string()),
        ("id".to_string(), "lower".to_string()),
        ("É".to_string(), "unicode".to_string()),
    ]);
    let bindings = RowBindings::with_params(params).with_variable("I", "loop");
    assert_eq!(
        bindings.substitute("i, I, id, ID, é, É"),
        "loop, loop, lower, lower, unicode, unicode"
    );
}

/// A negative field after a `-` never forms `--`, which would turn the
/// rest of the line into a comment.
#[test]
fn a_negative_field_never_forms_a_comment() {
    let mut row = HashMap::new();
    row.insert("delta".into(), Value::Integer(-5));
    let bindings = RowBindings::after_insert("orders", row);
    let result = bindings.substitute("UPDATE t SET n = n -NEW.delta WHERE id = 1");
    assert_eq!(result, "UPDATE t SET n = n -(-5) WHERE id = 1");
}

#[test]
fn substitute_new_fields() {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::String("ord-1".into()));
    row.insert("total".into(), Value::Float(99.99));

    let bindings = RowBindings::after_insert("orders", row);
    let sql = "INSERT INTO audit (id, amount) VALUES (NEW.id, NEW.total)";
    let result = bindings.substitute(sql);

    assert!(result.contains("'ord-1'"), "got: {result}");
    assert!(result.contains("99.99"), "got: {result}");
}

#[test]
fn substitute_tg_op() {
    let bindings = RowBindings::after_insert("orders", HashMap::new());
    let result = bindings.substitute("VALUES (TG_OP, TG_TABLE_NAME)");
    assert!(result.contains("'INSERT'"));
    assert!(result.contains("'orders'"));
}

#[test]
fn substitute_null_value() {
    let mut row = HashMap::new();
    row.insert("x".into(), Value::Null);
    let bindings = RowBindings::after_insert("c", row);
    let result = bindings.substitute("SELECT NEW.x");
    assert!(result.contains("NULL"));
}

#[test]
fn value_sql_literals() {
    assert_eq!(Value::Null.to_sql_literal(), "NULL");
    assert_eq!(Value::Bool(true).to_sql_literal(), "TRUE");
    assert_eq!(Value::Integer(42).to_sql_literal(), "42");
    assert_eq!(Value::String("hello".into()).to_sql_literal(), "'hello'");
    assert_eq!(Value::String("it's".into()).to_sql_literal(), "'it''s'");
}

#[test]
fn substitute_spaced_qualified_field_reference() {
    let mut row = HashMap::new();
    row.insert("id".into(), Value::String("as1".into()));
    let bindings = RowBindings::after_insert("orders", row);
    let result = bindings.substitute("VALUES (NEW . id | | '_log', NEW . id)");
    assert_eq!(result, "VALUES ('as1' | | '_log', 'as1')");
}

#[test]
fn substitute_keeps_decimal_timestamp_and_uuid_types() {
    let ts = nodedb_types::NdbDateTime::parse("2024-01-01 02:00:00").expect("valid timestamp");
    let dec: rust_decimal::Decimal = "123456789012345678.95".parse().expect("valid decimal");
    let whole_dec: rust_decimal::Decimal = "5".parse().expect("whole decimal");
    let uuid = "550e8400-e29b-41d4-a716-446655440000".to_string();

    let new_row = HashMap::from([
        ("d".to_string(), Value::Decimal(dec)),
        ("w".to_string(), Value::Decimal(whole_dec)),
        ("ts".to_string(), Value::NaiveDateTime(ts)),
        ("u".to_string(), Value::Uuid(uuid.clone())),
    ]);
    let old_row = HashMap::from([
        ("d".to_string(), Value::Decimal(dec)),
        ("ts".to_string(), Value::NaiveDateTime(ts)),
    ]);
    let bindings = RowBindings::after_update("s_t", old_row, new_row);
    let sql = "SELECT NEW.d + 0.05, NEW.w, NEW.ts + INTERVAL '2 hours', OLD.ts, NEW.u";
    let result = bindings.substitute(sql);
    assert_eq!(
        result,
        format!(
            "SELECT 123456789012345678.95 + 0.05, NUMERIC '5', \
             TIMESTAMP '{}' + INTERVAL '2 hours', TIMESTAMP '{}', UUID '{uuid}'",
            ts.to_iso8601(),
            ts.to_iso8601()
        )
    );
}
