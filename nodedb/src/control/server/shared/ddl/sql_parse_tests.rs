use super::{
    extract_clause, parse_ident_token, parse_sql_value, parse_stream_ident_token,
    resolve_name_token,
};

#[test]
fn name_token_follows_the_identifier_rule() {
    assert_eq!(resolve_name_token("Notes"), "notes");
    assert_eq!(resolve_name_token("\"Notes\""), "Notes");
    assert_eq!(resolve_name_token("\"a\"\"b\""), "a\"b");
    assert_eq!(resolve_name_token("\"\""), "\"\"");
}

#[test]
fn bare_ident_token_lowercases() {
    assert_eq!(parse_ident_token("MiXeD").expect("bare"), "mixed");
    assert_eq!(parse_ident_token("USERS").expect("bare"), "users");
}

#[test]
fn bare_lowercase_ident_token_is_unchanged() {
    assert_eq!(parse_ident_token("users").expect("bare"), "users");
}

#[test]
fn quoted_ident_token_preserves_case() {
    assert_eq!(parse_ident_token("\"MiXeD\"").expect("quoted"), "MiXeD");
    assert_eq!(
        parse_ident_token("\"MiXeD 雪\"").expect("quoted"),
        "MiXeD 雪"
    );
}

#[test]
fn quoted_lowercase_ident_token_is_unchanged() {
    assert_eq!(parse_ident_token("\"users\"").expect("quoted"), "users");
}

#[test]
fn malformed_ident_tokens_are_rejected() {
    // A name `check_identifier` rejects can name no stored object, so the
    // handler reports it instead of looking it up.
    for token in ["\"unterminated", "\"a\"\"b\"", "\"\"", "\"", "name;drop"] {
        let error = parse_ident_token(token).expect_err(token);
        assert_eq!(error.sqlstate, "42602", "{token}");
    }
}

#[test]
fn reserved_bare_ident_token_is_rejected() {
    // `CREATE COLLECTION match` is rejected by the same check, so no
    // collection named `match` exists to look up.
    assert!(parse_ident_token("match").is_err());
    assert_eq!(parse_ident_token("\"MATCH\"").expect("quoted"), "MATCH");
}

#[test]
fn stream_ident_token_keeps_topic_prefix() {
    assert_eq!(
        parse_stream_ident_token("topic:MiXeD").expect("bare topic"),
        "topic:mixed"
    );
    assert_eq!(
        parse_stream_ident_token("topic:\"MiXeD\"").expect("quoted topic"),
        "topic:MiXeD"
    );
    assert_eq!(
        parse_stream_ident_token("\"MiXeD\"").expect("change stream"),
        "MiXeD"
    );
}

#[test]
fn parse_sql_value_keeps_typed_literals_and_objects_typed() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    assert_eq!(
        parse_sql_value(&format!("UUID '{uuid}'"), &crs),
        Ok(nodedb_types::Value::Uuid(uuid.into()))
    );
    assert_eq!(
        parse_sql_value(&format!("'{uuid}'::UUID"), &crs),
        Ok(nodedb_types::Value::Uuid(uuid.into()))
    );
    assert_eq!(
        parse_sql_value("BYTEA '\\x01ff'", &crs),
        Ok(nodedb_types::Value::Bytes(vec![1, 0xff]))
    );
    assert_eq!(
        parse_sql_value(&format!("jsonb_build_object('u', UUID '{uuid}')"), &crs),
        Ok(nodedb_types::Value::Object(
            [("u".to_string(), nodedb_types::Value::Uuid(uuid.into()))].into()
        ))
    );
    let exact: rust_decimal::Decimal = "12.50".parse().expect("decimal");
    assert_eq!(
        parse_sql_value("12.50", &crs),
        Ok(nodedb_types::Value::Decimal(exact))
    );
    assert_eq!(
        parse_sql_value("12.50::decimal", &crs),
        Ok(nodedb_types::Value::Decimal(exact))
    );
}

#[test]
fn parse_sql_value_refuses_text_its_type_cannot_read() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    assert!(matches!(
        parse_sql_value("'nope'::uuid", &crs),
        Err(nodedb_sql::SqlError::InvalidTextRepresentation { .. })
    ));
    assert!(
        parse_sql_value("some_identifier", &crs).is_err(),
        "bare column identifier must not silently become a string literal"
    );
    assert!(matches!(
        parse_sql_value("no_such_function(1)", &crs),
        Err(nodedb_sql::SqlError::UndefinedFunction { .. })
    ));
}

#[test]
fn parse_sql_value_evaluates_volatile_functions() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    assert!(matches!(
        parse_sql_value("now()", &crs),
        Ok(nodedb_types::Value::DateTime(_))
    ));
    assert!(matches!(
        parse_sql_value("CURRENT_TIMESTAMP", &crs),
        Ok(nodedb_types::Value::DateTime(_))
    ));
    let u1 = parse_sql_value("gen_random_uuid()", &crs).expect("gen_random_uuid() #1");
    let u2 = parse_sql_value("gen_random_uuid()", &crs).expect("gen_random_uuid() #2");
    assert!(
        matches!(&u1, nodedb_types::Value::Uuid(_))
            || matches!(&u1, nodedb_types::Value::String(s) if s.len() == 36 && s.contains('-')),
        "expected UUID value, got {u1:?}"
    );
    assert!(
        matches!(&u2, nodedb_types::Value::Uuid(_))
            || matches!(&u2, nodedb_types::Value::String(s) if s.len() == 36 && s.contains('-')),
        "expected UUID value, got {u2:?}"
    );
    assert_ne!(u1, u2);
}

#[test]
fn parse_sql_value_decodes_numeric_array_literals() {
    let value = parse_sql_value(
        "ARRAY[1.0, 2, 3.5]",
        &nodedb_crs::CrsContext::builtin_only(),
    );

    assert_eq!(
        value,
        Ok(nodedb_types::Value::Array(vec![
            nodedb_types::Value::Float(1.0),
            nodedb_types::Value::Integer(2),
            nodedb_types::Value::Float(3.5),
        ]))
    );
}

#[test]
fn parse_sql_value_decodes_nested_arrays_and_strings() {
    let value = parse_sql_value(
        "ARRAY['rust', ARRAY[1, 2]]",
        &nodedb_crs::CrsContext::builtin_only(),
    );

    assert_eq!(
        value,
        Ok(nodedb_types::Value::Array(vec![
            nodedb_types::Value::String("rust".into()),
            nodedb_types::Value::Array(vec![
                nodedb_types::Value::Integer(1),
                nodedb_types::Value::Integer(2),
            ]),
        ]))
    );
}

#[test]
fn extract_clause_with_unicode_value_preserves_original_offsets() {
    let original = "TYPE ﬀﬀ DEFAULT 0 ASSERT $value > 0";
    let upper = original.to_uppercase();
    assert_eq!(
        extract_clause(&upper, original, "TYPE", &["TYPE", "DEFAULT", "ASSERT"]),
        Some("ﬀﬀ".to_string())
    );
}

#[test]
fn parse_sql_value_with_session_resolves_session_functions() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let session = nodedb_sql::SessionEvalContext::default()
        .with_current_user("u2")
        .with_session_user("alice")
        .with_current_database("d2")
        .with_client_encoding("LATIN1");

    assert_eq!(
        super::parse_sql_value_with_session("current_user", &crs, &session),
        Ok(nodedb_types::Value::String("u2".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("session_user", &crs, &session),
        Ok(nodedb_types::Value::String("alice".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("current_role", &crs, &session),
        Ok(nodedb_types::Value::String("u2".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("user", &crs, &session),
        Ok(nodedb_types::Value::String("u2".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("current_catalog", &crs, &session),
        Ok(nodedb_types::Value::String("d2".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("current_database()", &crs, &session),
        Ok(nodedb_types::Value::String("d2".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("pg_client_encoding()", &crs, &session),
        Ok(nodedb_types::Value::String("LATIN1".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("pg_encoding_to_char(6)", &crs, &session),
        Ok(nodedb_types::Value::String("UTF8".into()))
    );
    assert_eq!(
        super::parse_sql_value_with_session("upper(current_user)", &crs, &session),
        Ok(nodedb_types::Value::String("U2".into()))
    );
}

#[test]
fn parse_constant_sql_value_rejects_non_constants_and_trailing_sql() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let session = nodedb_sql::SessionEvalContext::default().with_current_user("alice");

    assert_eq!(
        super::parse_constant_sql_value_with_session("90", &crs, &session),
        Ok(nodedb_types::Value::Integer(90))
    );
    assert_eq!(
        super::parse_constant_sql_value_with_session("1 + 2", &crs, &session),
        Ok(nodedb_types::Value::Integer(3))
    );
    assert_eq!(
        super::parse_constant_sql_value_with_session("'it''s ok'", &crs, &session),
        Ok(nodedb_types::Value::String("it's ok".into()))
    );
    assert_eq!(
        super::parse_constant_sql_value_with_session("ARRAY[1, 2]", &crs, &session),
        Ok(nodedb_types::Value::Array(vec![
            nodedb_types::Value::Integer(1),
            nodedb_types::Value::Integer(2),
        ]))
    );
    assert_eq!(
        super::parse_constant_sql_value_with_session("current_user", &crs, &session),
        Ok(nodedb_types::Value::String("alice".into()))
    );

    for rejected in [
        "",
        "some_identifier",
        "x + 1",
        "(SELECT 1)",
        "EXISTS (SELECT 1)",
        "1; DROP TABLE users",
        "unknown_fn(1)",
        "ARRAY[some_col]",
    ] {
        assert!(
            super::parse_constant_sql_value_with_session(rejected, &crs, &session).is_err(),
            "must reject non-constant '{rejected}'"
        );
    }
}
