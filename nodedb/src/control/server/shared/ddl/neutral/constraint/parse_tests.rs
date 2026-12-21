use super::*;
use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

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
