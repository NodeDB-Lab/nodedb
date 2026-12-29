use super::*;
use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

fn row(v: serde_json::Value) -> nodedb_types::Value {
    nodedb_types::Value::from(v)
}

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
    let old = row(serde_json::json!({"x": 1}));
    let new = row(serde_json::json!({"x": 2}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"x": 1}));
    let new = row(serde_json::json!({"x": 2}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"sealed": false, "amount": 100}));
    let new = row(serde_json::json!({"sealed": false, "amount": 200}));
    assert!(
        check_transition_predicates_value(
            "coll",
            std::slice::from_ref(&check),
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );

    // OLD.sealed = true → predicate fails
    let old_sealed = row(serde_json::json!({"sealed": true, "amount": 100}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"amount": 100}));
    let new = row(serde_json::json!({"amount": 200}));
    assert!(
        check_transition_predicates_value(
            "coll",
            std::slice::from_ref(&check),
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        )
        .is_ok()
    );

    // 50 >= 100 → fail
    let new_less = row(serde_json::json!({"amount": 50}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({}));
    let new = row(serde_json::json!({}));
    // c1 passes but c2 fails → overall failure
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"x": 1}));
    let new = row(serde_json::json!({"x": 2}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"x": 1}));
    let new = row(serde_json::json!({"x": 2}));
    assert!(
        check_transition_predicates_value(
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
    let old = row(serde_json::json!({"divisor": 0}));
    let new = row(serde_json::json!({"amount": 10}));
    assert!(matches!(
        check_transition_predicates_value(
            "coll",
            &[check],
            &old,
            &new,
            &nodedb_crs::CrsContext::builtin_only()
        ),
        Err(ErrorCode::DivisionByZero)
    ));
}

#[test]
fn non_boolean_predicate_follows_general_check_rule() {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let old = row(serde_json::json!({"approved": 0, "amount": 10}));

    // Integer 0 rejects; non-zero integer admits, matching general CHECK.
    let int_check = make_check("approved_flag", SqlExpr::Column("approved".into()));
    assert!(matches!(
        check_transition_predicates_value(
            "coll",
            std::slice::from_ref(&int_check),
            &old,
            &row(serde_json::json!({"approved": 0})),
            &crs,
        ),
        Err(ErrorCode::TransitionCheckViolation { .. })
    ));
    assert!(
        check_transition_predicates_value(
            "coll",
            &[int_check],
            &old,
            &row(serde_json::json!({"approved": 1})),
            &crs,
        )
        .is_ok()
    );

    // Arithmetic yielding 0 rejects.
    let diff_check = make_check(
        "diff",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: BinaryOp::Sub,
            right: Box::new(SqlExpr::OldColumn("amount".into())),
        },
    );
    assert!(matches!(
        check_transition_predicates_value(
            "coll",
            &[diff_check],
            &old,
            &row(serde_json::json!({"amount": 10})),
            &crs,
        ),
        Err(ErrorCode::TransitionCheckViolation { .. })
    ));

    // Other non-boolean values (string, float) reject rather than admitting.
    for val in [
        row(serde_json::json!({"v": "yes"})),
        row(serde_json::json!({"v": ""})),
        row(serde_json::json!({"v": 1.5})),
        row(serde_json::json!({"v": 0.0})),
    ] {
        let check = make_check("non_bool", SqlExpr::Column("v".into()));
        assert!(
            matches!(
                check_transition_predicates_value("coll", &[check], &old, &val, &crs),
                Err(ErrorCode::TransitionCheckViolation { .. })
            ),
            "must reject non-boolean value {val:?}"
        );
    }
}

#[test]
fn typed_decimal_and_duration_compare_by_value_not_text() {
    use nodedb_types::{NdbDuration, Value};
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    let crs = nodedb_crs::CrsContext::builtin_only();
    let row = |k: &str, v: Value| Value::Object(HashMap::from([(k.to_string(), v)]));

    let amt_check = make_check(
        "mono_amt",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: BinaryOp::GtEq,
            right: Box::new(SqlExpr::OldColumn("amount".into())),
        },
    );
    // 9.00 -> 10.00 must pass (lexicographically "10.00" < "9.00").
    assert!(
        check_transition_predicates_value(
            "coll",
            std::slice::from_ref(&amt_check),
            &row("amount", Value::Decimal(Decimal::from_str("9.00").unwrap())),
            &row(
                "amount",
                Value::Decimal(Decimal::from_str("10.00").unwrap())
            ),
            &crs,
        )
        .is_ok()
    );
    // 100.00 -> 20.00 must reject (lexicographically "20.00" > "100.00").
    assert!(matches!(
        check_transition_predicates_value(
            "coll",
            &[amt_check],
            &row(
                "amount",
                Value::Decimal(Decimal::from_str("100.00").unwrap())
            ),
            &row(
                "amount",
                Value::Decimal(Decimal::from_str("20.00").unwrap())
            ),
            &crs,
        ),
        Err(ErrorCode::TransitionCheckViolation { .. })
    ));

    let dur_check = make_check(
        "mono_dur",
        SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("dur".into())),
            op: BinaryOp::GtEq,
            right: Box::new(SqlExpr::OldColumn("dur".into())),
        },
    );
    let two_hours = NdbDuration::from_micros(2 * 3_600_000_000);
    let one_day = NdbDuration::from_micros(24 * 3_600_000_000);
    assert!(
        check_transition_predicates_value(
            "coll",
            std::slice::from_ref(&dur_check),
            &row("dur", Value::Duration(two_hours)),
            &row("dur", Value::Duration(one_day)),
            &crs,
        )
        .is_ok()
    );
    assert!(matches!(
        check_transition_predicates_value(
            "coll",
            &[dur_check],
            &row("dur", Value::Duration(one_day)),
            &row("dur", Value::Duration(two_hours)),
            &crs,
        ),
        Err(ErrorCode::TransitionCheckViolation { .. })
    ));
}
