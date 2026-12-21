use super::*;
use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

fn make_check(name: &str, predicate: SqlExpr) -> TransitionCheckDef {
    TransitionCheckDef {
        name: name.to_string(),
        predicate,
    }
}

#[test]
fn simple_true_predicate() {
    // Predicate: TRUE (literal)
    let check = make_check(
        "always_pass",
        SqlExpr::Literal(nodedb_types::Value::Bool(true)),
    );
    let old = serde_json::json!({"x": 1});
    let new = serde_json::json!({"x": 2});
    assert!(
        check_transition_predicates(
            "coll",
            &[check],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn simple_false_predicate() {
    let check = make_check(
        "always_fail",
        SqlExpr::Literal(nodedb_types::Value::Bool(false)),
    );
    let old = serde_json::json!({"x": 1});
    let new = serde_json::json!({"x": 2});
    assert!(
        check_transition_predicates(
            "coll",
            &[check],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn old_equals_new_column_check() {
    // Predicate: OLD.sealed = FALSE (i.e., can only update if not sealed)
    let check = make_check(
        "not_sealed",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::OldColumn("sealed".into())),
            op: BinaryOp::Eq,
            right: Box::new(SqlExpr::Literal(nodedb_types::Value::Bool(false))),
        },
    );

    // OLD.sealed = false → predicate passes
    let old = serde_json::json!({"sealed": false, "amount": 100});
    let new = serde_json::json!({"sealed": false, "amount": 200});
    assert!(
        check_transition_predicates(
            "coll",
            std::slice::from_ref(&check),
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );

    // OLD.sealed = true → predicate fails
    let old_sealed = serde_json::json!({"sealed": true, "amount": 100});
    assert!(
        check_transition_predicates(
            "coll",
            std::slice::from_ref(&check),
            &old_sealed,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn amount_cannot_decrease() {
    // Predicate: NEW.amount >= OLD.amount
    let check = make_check(
        "no_decrease",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: BinaryOp::GtEq,
            right: Box::new(SqlExpr::OldColumn("amount".into())),
        },
    );

    // 200 >= 100 → ok
    let old = serde_json::json!({"amount": 100});
    let new = serde_json::json!({"amount": 200});
    assert!(
        check_transition_predicates(
            "coll",
            std::slice::from_ref(&check),
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );

    // 50 >= 100 → fail
    let new_less = serde_json::json!({"amount": 50});
    assert!(
        check_transition_predicates(
            "coll",
            &[check],
            &old,
            &new_less,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn multiple_checks_all_must_pass() {
    let c1 = make_check("c1", SqlExpr::Literal(nodedb_types::Value::Bool(true)));
    let c2 = make_check("c2", SqlExpr::Literal(nodedb_types::Value::Bool(false)));
    let old = serde_json::json!({});
    let new = serde_json::json!({});
    // c1 passes but c2 fails → overall failure
    assert!(
        check_transition_predicates(
            "coll",
            &[c1, c2],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn empty_checks_passes() {
    let old = serde_json::json!({"x": 1});
    let new = serde_json::json!({"x": 2});
    assert!(
        check_transition_predicates(
            "coll",
            &[],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn null_result_passes_transition_check() {
    // Missing column evaluates to NULL (UNKNOWN); Edge::TransitionCheck admits UNKNOWN.
    let check = make_check("null_check", SqlExpr::OldColumn("nonexistent".into()));
    let old = serde_json::json!({"x": 1});
    let new = serde_json::json!({"x": 2});
    assert!(
        check_transition_predicates(
            "coll",
            &[check],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );
}

#[test]
fn division_by_zero_predicate_errors_with_division_by_zero_code() {
    // Predicate: NEW.amount / OLD.divisor >= 1, with OLD.divisor = 0.
    // A division-by-zero is an evaluation error surfaced as SQLSTATE 22012
    // (`ErrorCode::DivisionByZero`), not this check's own violation code.
    let check = make_check(
        "ratio",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("amount".into())),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::OldColumn("divisor".into())),
            }),
            op: BinaryOp::GtEq,
            right: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
        },
    );
    let old = serde_json::json!({"divisor": 0});
    let new = serde_json::json!({"amount": 10});
    assert!(matches!(
        check_transition_predicates(
            "coll",
            &[check],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(ErrorCode::DivisionByZero)
    ));
}
