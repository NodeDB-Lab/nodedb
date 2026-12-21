use super::*;

#[test]
fn standalone_boolean_and_null_literals_fail_closed() {
    for expr in ["true", "TRUE", "(true)"] {
        assert!(
            matches!(parse_predicate(expr), Ok(RlsPredicate::AlwaysTrue)),
            "'{expr}' must parse to AlwaysTrue"
        );
    }
    for expr in ["false", "FALSE", "(false)", "null", "NULL", "(null)"] {
        assert!(
            matches!(parse_predicate(expr), Ok(RlsPredicate::AlwaysFalse)),
            "'{expr}' must parse to AlwaysFalse"
        );
    }
}

#[test]
fn standalone_boolean_and_null_literals_in_compound_expressions() {
    assert!(matches!(
        parse_predicate("NOT false"),
        Ok(RlsPredicate::Not(inner)) if matches!(*inner, RlsPredicate::AlwaysFalse)
    ));
    assert!(matches!(
        parse_predicate("false OR user_id = $auth.id"),
        Ok(RlsPredicate::Or(children))
            if matches!(children.as_slice(), [RlsPredicate::AlwaysFalse, RlsPredicate::Compare { .. }])
    ));
    assert!(matches!(
        parse_predicate("user_id = $auth.id AND false"),
        Ok(RlsPredicate::And(children))
            if matches!(children.as_slice(), [RlsPredicate::Compare { .. }, RlsPredicate::AlwaysFalse])
    ));
    assert!(matches!(
        parse_predicate("(user_id = $auth.id OR false) AND true"),
        Ok(RlsPredicate::And(children))
            if matches!(
                children.as_slice(),
                [RlsPredicate::Or(_), RlsPredicate::AlwaysTrue]
            )
    ));
}

#[test]
fn non_boolean_standalone_literals_are_rejected() {
    for expr in ["0", "1", "-5", "'hello'", "NOT 0", "(0)"] {
        assert!(
            matches!(
                parse_predicate(expr),
                Err(PredicateParseError::InvalidLiteral(_))
            ),
            "'{expr}' must be rejected as an invalid standalone literal"
        );
    }
}

#[test]
fn numeric_comparison_still_parses() {
    assert!(matches!(
        parse_predicate("0 = 0").unwrap(),
        RlsPredicate::CompareValues {
            op: CompareOp::Eq,
            ..
        }
    ));
}

#[test]
fn tenant_key_parses_and_validates() {
    let pred = parse_predicate("tenant_id = $auth.tenant_key").expect("parse tenant_key");
    validate_auth_refs(&pred).expect("tenant_key must be a known $auth field");
    assert!(matches!(
        &pred,
        RlsPredicate::Compare {
            field,
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef(auth_field),
        } if field == "tenant_id" && auth_field == "tenant_key"
    ));
}

#[test]
fn sub_parses_and_validates_like_id() {
    let pred = parse_predicate("owner_id = $auth.sub").expect("parse $auth.sub");
    validate_auth_refs(&pred).expect("$auth.sub must be a known $auth field");
    assert!(matches!(
        &pred,
        RlsPredicate::Compare {
            field,
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef(auth_field),
        } if field == "owner_id" && auth_field == "sub"
    ));
}
