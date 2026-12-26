use super::*;
use crate::bridge::expr_eval::{BinaryOp, SqlExpr};
use nodedb_types::Value;

#[test]
fn logical_separator_after_expanding_unicode_preserves_original_offsets() {
    let expr = parse_transition_predicate("OLD.ﬀﬀ = TRUE AND OLD.x = TRUE")
        .expect("transition predicate should parse");
    assert!(matches!(
        expr,
        SqlExpr::BinaryOp {
            op: BinaryOp::And,
            ..
        }
    ));
}

#[test]
fn non_ascii_predicate_does_not_index_inside_utf8() {
    parse_transition_predicate("OLD.é = TRUE")
        .expect("non-ASCII transition predicate should parse");
}

#[test]
fn unterminated_or_single_quote_returns_syntax_error_without_panic() {
    for bad in [
        "OLD.x = '",
        "OLD.x = \"",
        "OLD.x = 'abc",
        "OLD.x = abc'",
        "OLD.x = \"abc",
        "OLD.x = '\"",
    ] {
        let err = parse_transition_predicate(bad)
            .expect_err(&format!("unterminated quote '{bad}' must fail"));
        assert_eq!(err.sqlstate, "42601", "for input: {bad}");
    }
}

#[test]
fn empty_quoted_literal_parses_as_empty_string() {
    for expr_str in ["OLD.x = ''", "OLD.x = \"\""] {
        let expr = parse_transition_predicate(expr_str).expect("empty quoted string parses");
        assert!(matches!(
            expr,
            SqlExpr::BinaryOp {
                op: BinaryOp::Eq,
                right,
                ..
            } if matches!(*right, SqlExpr::Literal(nodedb_types::Value::String(ref s)) if s.is_empty())
        ));
    }
}

#[test]
fn transition_predicate_parses_like_and_ilike_variants() {
    let doc_expr = parse_transition_predicate(
        "OLD.status != 'draft' OR NEW.invoice_number NOT LIKE 'DRAFT-%'",
    )
    .expect("documented transition predicate should parse");
    assert!(matches!(
        doc_expr,
        SqlExpr::BinaryOp {
            op: BinaryOp::Or,
            ..
        }
    ));

    for (sql, negated, func) in [
        ("NEW.code LIKE 'INV-%'", false, "like"),
        ("NEW.code NOT LIKE 'DRAFT-%'", true, "like"),
        ("NEW.code ILIKE 'inv-%'", false, "ilike"),
        ("NEW.code NOT ILIKE 'draft-%'", true, "ilike"),
    ] {
        let expr = parse_transition_predicate(sql).expect(sql);
        if negated {
            let SqlExpr::Negate(inner) = expr else {
                panic!("expected negated expression for {sql}, got {expr:?}");
            };
            let SqlExpr::Cast { expr: call, .. } = *inner else {
                panic!("expected bool cast inside NOT for {sql}, got {inner:?}");
            };
            assert!(
                matches!(*call, SqlExpr::Function { ref name, ref args } if name == func && args.len() == 2),
                "expected {func} call for {sql}, got {call:?}"
            );
        } else {
            assert!(
                matches!(expr, SqlExpr::Function { ref name, ref args } if name == func && args.len() == 2),
                "expected {func} call for {sql}, got {expr:?}"
            );
        }
    }
}

#[test]
fn transition_predicate_evaluates_like_edge_cases_and_whitespace() {
    use nodedb_types::Value;
    let crs = nodedb_crs::CrsContext::builtin_only();
    let old_doc = Value::Object(std::collections::HashMap::from([(
        "status".into(),
        Value::String("draft".into()),
    )]));
    let draft_new = Value::Object(std::collections::HashMap::from([
        ("invoice_number".into(), Value::String("DRAFT-1".into())),
        ("code".into(), Value::String("50%".into())),
        ("msg".into(), Value::String("foo LIKE bar".into())),
        ("quote".into(), Value::String("it's ok".into())),
    ]));
    let final_new = Value::Object(std::collections::HashMap::from([
        ("invoice_number".into(), Value::String("INV-1".into())),
        ("code".into(), Value::String("500".into())),
        ("msg".into(), Value::String("foo LIKE bar".into())),
        ("quote".into(), Value::String("it's ok".into())),
    ]));

    // Multi-space / tab / newline NOT LIKE, parenthesized operand, unary NOT.
    for sql in [
        "OLD.status != 'draft' OR NEW.invoice_number NOT  LIKE 'DRAFT-%'",
        "OLD.status != 'draft' OR (NEW.invoice_number) NOT\tLIKE 'DRAFT-%'",
        "OLD.status != 'draft' OR NOT (NEW.invoice_number LIKE 'DRAFT-%')",
    ] {
        let expr = parse_transition_predicate(sql).expect(sql);
        assert_eq!(
            expr.eval_with_old(&draft_new, &old_doc, &crs).unwrap(),
            Value::Bool(false),
            "must reject draft invoice for: {sql}"
        );
        assert_eq!(
            expr.eval_with_old(&final_new, &old_doc, &crs).unwrap(),
            Value::Bool(true),
            "must admit official invoice for: {sql}"
        );
    }

    // ESCAPE clause, doubled single quotes, double-quoted literal containing LIKE, AND inside literal.
    let esc = parse_transition_predicate("NEW.code LIKE '50!%' ESCAPE '!'").unwrap();
    assert_eq!(
        esc.eval_with_old(&draft_new, &old_doc, &crs).unwrap(),
        Value::Bool(true)
    );
    assert_eq!(
        esc.eval_with_old(&final_new, &old_doc, &crs).unwrap(),
        Value::Bool(false)
    );

    let q = parse_transition_predicate("NEW.quote LIKE 'it''s%'").unwrap();
    assert_eq!(
        q.eval_with_old(&draft_new, &old_doc, &crs).unwrap(),
        Value::Bool(true)
    );

    let dq = parse_transition_predicate("NEW.msg = \"foo LIKE bar\"").unwrap();
    assert_eq!(
        dq.eval_with_old(&draft_new, &old_doc, &crs).unwrap(),
        Value::Bool(true)
    );

    let and_in_lit =
        parse_transition_predicate("NEW.msg LIKE 'foo%AND%' OR NEW.msg = 'foo LIKE bar'").unwrap();
    assert_eq!(
        and_in_lit
            .eval_with_old(&draft_new, &old_doc, &crs)
            .unwrap(),
        Value::Bool(true)
    );

    // NULL propagates as NULL (admitted by SQL CHECK 3VL).
    let null_new = Value::Object(std::collections::HashMap::from([(
        "invoice_number".into(),
        Value::Null,
    )]));
    let not_like = parse_transition_predicate("NEW.invoice_number NOT LIKE 'DRAFT-%'").unwrap();
    assert_eq!(
        not_like.eval_with_old(&null_new, &old_doc, &crs).unwrap(),
        Value::Null
    );

    // Unknown qualifier is rejected cleanly.
    assert_eq!(
        parse_transition_predicate("FOO.bar = 1")
            .unwrap_err()
            .sqlstate,
        "42601"
    );
}

#[test]
fn transition_predicate_rejects_non_deterministic_functions() {
    for sql in [
        "NEW.due > now()",
        "NEW.id != uuid_v4()",
        "NEW.actor = current_user()",
    ] {
        let err = parse_transition_predicate(sql).expect_err(sql);
        assert_eq!(err.sqlstate, "42601", "expected 42601 for {sql}");
    }
}

#[test]
fn transition_predicate_accepts_an_exponent_and_a_leading_plus() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let old = Value::Null;
    let new = Value::Object(std::collections::HashMap::from([(
        "rate".into(),
        Value::Float(0.5),
    )]));
    for (sql, expected) in [
        ("NEW.rate >= 1e-5", true),
        ("NEW.rate <= 1E6", true),
        ("NEW.rate >= +1", false),
        ("NEW.rate >= -1", true),
    ] {
        let expr = parse_transition_predicate(sql).expect(sql);
        let got = expr.eval_with_old(&new, &old, &crs).unwrap();
        assert_eq!(got, Value::Bool(expected), "{sql}");
    }
}
