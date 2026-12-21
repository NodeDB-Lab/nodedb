use super::*;

/// Every clause form the write path evaluates stays accepted.
#[test]
fn evaluable_clause_expressions_are_accepted() {
    for (clause, expr) in [
        ("DEFAULT", "'draft'"),
        ("DEFAULT", "1"),
        ("DEFAULT", "0"),
        ("VALUE", "'server_computed'"),
        ("VALUE", "name"),
        ("VALUE", "LOWER(REPLACE(title, ' ', '-'))"),
    ] {
        validate_injected_expr("f", clause, expr)
            .unwrap_or_else(|e| panic!("{clause} {expr} must be accepted: {}", e.message));
    }
}

/// An unregistered function name raises `42883` rather than storing `Null`
/// on every write.
#[test]
fn an_unregistered_function_raises_undefined_function() {
    let error = validate_injected_expr("status", "DEFAULT", "no_such_function()")
        .expect_err("an unregistered function must refuse");
    assert_eq!(error.sqlstate, "42883");
    assert!(
        error.message.contains("status"),
        "the error must name the field: {}",
        error.message
    );
}

/// The same refusal covers a `VALUE` clause, and names that clause.
#[test]
fn an_unregistered_function_in_a_value_clause_names_the_clause() {
    let error = validate_injected_expr("computed", "VALUE", "no_such_function()")
        .expect_err("an unregistered function must refuse");
    assert_eq!(error.sqlstate, "42883");
    assert!(
        error.message.contains("VALUE"),
        "the error must name the clause: {}",
        error.message
    );
}

/// A function the write path refuses as non-deterministic is refused at
/// declaration with `42601`.
#[test]
fn a_non_deterministic_function_is_refused() {
    for expr in ["now()", "uuid_v7()", "nextval('s')"] {
        let error = validate_injected_expr("at", "DEFAULT", expr)
            .expect_err("a non-deterministic function must refuse");
        assert_eq!(error.sqlstate, "42601", "on {expr}");
    }
}

/// A bare generator keyword or a niladic volatile call reads as a field on
/// the write path, so it is refused at declaration.
#[test]
fn a_bare_generator_keyword_is_refused() {
    for (clause, expr) in [
        ("DEFAULT", "UUID_V7"),
        ("DEFAULT", "ulid"),
        ("VALUE", "current_timestamp"),
    ] {
        let error = validate_injected_expr("f", clause, expr)
            .expect_err("a volatile classification must refuse");
        assert_eq!(error.sqlstate, "42601", "on {clause} {expr}");
    }
}

/// A malformed expression is a syntax error, not a stored clause.
#[test]
fn a_malformed_expression_is_refused() {
    let error = validate_injected_expr("f", "DEFAULT", "'unterminated")
        .expect_err("a malformed expression must refuse");
    assert_eq!(error.sqlstate, "42601");
}
