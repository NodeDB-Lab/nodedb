use super::*;

#[test]
fn parses_bare_and_combined_clauses() {
    assert_eq!(
        parse_query("SHOW SESSIONS;").expect("bare"),
        SessionQuerySpec::default()
    );
    let parsed =
        parse_query("SHOW SESSIONS IN DATABASE prod FOR USER 'alice' WHERE user_id = 42 LIMIT 3;")
            .expect("combined");
    assert_eq!(
        parsed.database,
        Some(RefToken {
            text: "prod".into(),
            quoted: false
        })
    );
    assert_eq!(
        parsed.user,
        Some(RefToken {
            text: "alice".into(),
            quoted: true
        })
    );
    assert_eq!(parsed.limit, Some(3));
    assert!(parsed.predicate.is_some());
}

#[test]
fn rejects_invalid_syntax_unknown_column_and_bad_limit() {
    let trailing = parse_query("SHOW SESSIONS BOGUS").expect_err("trailing");
    assert_eq!(trailing.sqlstate, sqlstate::SYNTAX_ERROR);

    let unknown_col = parse_query("SHOW SESSIONS WHERE no_such_col = 1").expect_err("col");
    assert_eq!(unknown_col.sqlstate, sqlstate::UNDEFINED_COLUMN);

    let bad_int = parse_query("SHOW SESSIONS WHERE user_id = 'abc'").expect_err("int");
    assert_eq!(bad_int.sqlstate, sqlstate::INVALID_TEXT_REPRESENTATION);

    let mismatch = parse_query("SHOW SESSIONS WHERE db_user = 42").expect_err("mismatch");
    assert_eq!(mismatch.sqlstate, sqlstate::DATATYPE_MISMATCH);

    let neg_limit = parse_query("SHOW SESSIONS LIMIT -1").expect_err("neg limit");
    assert_eq!(neg_limit.sqlstate, sqlstate::INVALID_LIMIT_VALUE);
}
