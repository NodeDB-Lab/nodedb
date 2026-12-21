use super::*;

fn constraint() -> CheckConstraintDef {
    CheckConstraintDef {
        name: "c".into(),
        check_sql: "unused".into(),
        has_subquery: true,
    }
}

#[test]
fn match_query_uses_ast_serialization_for_quoted_identifiers_and_literals() {
    let statements = parse_check_wrapper(
        "'x' IN (SELECT \"value\" FROM \"odd FROM WHERE\" WHERE \"note\" = 'WHERE FROM')",
        &constraint(),
    )
    .expect("wrapper");
    let parsed = parse_in_subquery_check(&statements, &constraint()).expect("valid IN subquery");
    assert!(parsed.match_sql.contains("\"odd FROM WHERE\""));
    assert!(parsed.match_sql.contains("'WHERE FROM'"));
    assert!(!parsed.negated);
}

#[test]
fn rejects_non_top_level_and_unsupported_subquery_shapes() {
    for expression in [
        "'x' IN (SELECT value FROM roles) OR true",
        "'x' IN (SELECT value FROM roles JOIN other ON true)",
        "'x' IN (SELECT value, other FROM roles)",
        "'x' IN (SELECT value FROM roles GROUP BY value)",
        "NULLIF(NEW.role, NEW.role) IN (SELECT value FROM roles)",
        "\"NEW\".role IN (SELECT value FROM roles)",
        "\"NEW\".\"role\" IN (SELECT value FROM roles)",
        "$1 IN (SELECT value FROM roles)",
        "? IN (SELECT value FROM roles)",
    ] {
        assert!(
            validate_in_subquery_check(expression).is_err(),
            "{expression}"
        );
    }
}

#[test]
fn preserves_not_in_and_null_left_operand_semantics() {
    let not_in = parse_check_wrapper("'x' NOT IN (SELECT value FROM roles)", &constraint())
        .and_then(|statements| parse_in_subquery_check(&statements, &constraint()))
        .expect("NOT IN");
    assert!(not_in.negated);
    let null_lhs = parse_check_wrapper("NULL IN (SELECT value FROM roles)", &constraint())
        .and_then(|statements| parse_in_subquery_check(&statements, &constraint()))
        .expect("NULL IN");
    assert!(is_sql_null(&null_lhs.lhs));
}

#[test]
fn ast_binding_replaces_only_new_compound_identifiers() {
    let mut fields = HashMap::new();
    fields.insert(
        "name".to_string(),
        nodedb_types::Value::String("admin".into()),
    );
    let mut statements = parse_check_wrapper(
        "NEW.name IN (SELECT name FROM roles WHERE note = 'NEW.name') -- NEW.name\n",
        &constraint(),
    )
    .expect("wrapper");
    let expression = check_wrapper_expression_mut(&mut statements, &constraint()).expect("expr");
    bind_new_references(expression, &fields, &constraint()).expect("bind");
    let rendered = statements[0].to_string();
    assert!(rendered.contains("'admin' IN"));
    assert!(rendered.contains("'NEW.name'"));
}

#[test]
fn ast_binding_rejects_non_scalar_values_instead_of_binding_null() {
    let mut fields = HashMap::new();
    fields.insert(
        "role".to_string(),
        nodedb_types::Value::Array(vec![nodedb_types::Value::String("admin".into())]),
    );
    let mut statements = parse_check_wrapper("NEW.role IN (SELECT name FROM roles)", &constraint())
        .expect("wrapper");
    let expression = check_wrapper_expression_mut(&mut statements, &constraint()).expect("expr");
    assert!(bind_new_references(expression, &fields, &constraint()).is_err());
}

#[test]
fn response_payload_limit_is_small_and_explicit() {
    assert_eq!(MAX_CHECK_RESPONSE_PAYLOAD_BYTES, 64 * 1024);
}

fn count_of(json: &str) -> Result<u64, &'static str> {
    decode_match_count(
        crate::data::executor::response_codec::decode_payload_value(json.as_bytes())
            .expect("json payload"),
    )
}

#[test]
fn count_decoder_requires_one_nonnegative_integer_count() {
    assert_eq!(count_of("{\"cnt\":0}"), Ok(0));
    assert_eq!(count_of("[{\"cnt\":2}]"), Ok(2));
    for malformed in ["[]", "{\"cnt\":-1}", "{\"cnt\":1.0}", "{\"other\":1}"] {
        assert!(count_of(malformed).is_err(), "{malformed}");
    }
}

/// A native count row decodes to the count its plain form holds.
#[test]
fn a_native_count_row_decodes() {
    use nodedb_types::Value;

    let row = Value::Object([("cnt".to_string(), Value::Integer(3))].into());
    let native = zerompk::to_msgpack_vec(&row).expect("encode native");
    let payload = crate::data::executor::response_codec::encode_binary_rows(&[native]);
    let decoded = crate::data::executor::response_codec::decode_row_payload_value(
        &payload,
        crate::data::executor::response_codec::RowContext::Flat,
    )
    .expect("native count row decodes");
    assert_eq!(decode_match_count(decoded), Ok(3));
}
