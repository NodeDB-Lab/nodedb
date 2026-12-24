// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_physical::physical_plan::{CheckFacts, CheckMembershipWire};

use super::*;

const IN_ROLES: &str = "NEW.role IN (SELECT name FROM roles)";

fn membership(negated: bool) -> CompiledCheckConstraint {
    CompiledCheckConstraint::compile(&CheckConstraintWire {
        name: "role_ok".into(),
        check_sql: IN_ROLES.into(),
        membership: Some(CheckMembershipWire {
            operand_sql: "role".into(),
            negated,
        }),
    })
}

fn facts(check_sql: &str, values: Vec<Value>) -> CheckSubqueries {
    CheckSubqueries::Resolved(
        vec![CheckFacts {
            constraint: "role_ok".into(),
            check_sql: check_sql.into(),
            values: Value::Array(values),
        }]
        .into(),
    )
}

fn row(role: Value) -> Value {
    Value::Object(HashMap::from([("role".to_string(), role)]))
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn admits(negated: bool, role: Value, values: Vec<Value>) -> bool {
    membership(negated)
        .evaluate(
            &row(role),
            &CrsContext::builtin_only(),
            &facts(IN_ROLES, values),
        )
        .is_ok()
}

/// Rejects an `IN` that stores `ghost`. Turns red when `evaluate` returns
/// `Ok` for a membership body.
#[test]
fn in_admits_a_member_and_refuses_a_stranger() {
    assert!(admits(false, text("admin"), vec![text("admin")]));
    assert!(!admits(false, text("ghost"), vec![text("admin")]));
    assert!(!admits(false, text("ghost"), Vec::new()));
}

/// Rejects a `NOT IN` that refuses a stranger. Turns red when `negated` is
/// dropped from the comparison.
#[test]
fn not_in_refuses_a_member_and_admits_a_stranger() {
    assert!(!admits(true, text("admin"), vec![text("admin")]));
    assert!(admits(true, text("ghost"), vec![text("admin")]));
    assert!(admits(true, text("ghost"), Vec::new()));
}

/// Rejects a two-valued NULL: an unmatched operand over a set with a NULL is
/// UNKNOWN, which a `CHECK` admits. Turns red when the facts drop their NULL.
#[test]
fn a_null_in_the_set_makes_an_unmatched_operand_unknown() {
    let with_null = || vec![text("admin"), Value::Null];
    assert!(admits(false, text("ghost"), with_null()));
    assert!(admits(true, text("ghost"), with_null()));
    assert!(!admits(true, text("admin"), with_null()));
}

/// Rejects a NULL operand read as FALSE. Turns red when `Edge::Check` is
/// replaced with a `WHERE` edge.
#[test]
fn a_null_operand_is_unknown() {
    assert!(admits(false, Value::Null, vec![text("admin")]));
    assert!(admits(true, Value::Null, vec![text("admin")]));
}

/// Rejects a stored row nothing judged. Turns red when `Unresolved` answers
/// `Ok`, or when the values of another definition are accepted.
#[test]
fn a_write_without_the_values_is_refused() {
    let check = membership(false);
    let crs = CrsContext::builtin_only();
    let stale = facts("NEW.role IN (SELECT name FROM other)", vec![text("admin")]);
    for subqueries in [CheckSubqueries::Unresolved, stale] {
        let refusal = check
            .evaluate(&row(text("admin")), &crs, &subqueries)
            .expect_err("no values of this constraint");
        assert!(
            matches!(&refusal, ErrorCode::Unsupported { detail } if detail.contains("role_ok")),
            "{refusal:?}"
        );
    }
}

/// Rejects a replay that judges again. Turns red when `Judged` reads as
/// `Unresolved`.
#[test]
fn a_judged_row_is_not_judged_again() {
    let judged = membership(false).evaluate(
        &row(text("ghost")),
        &CrsContext::builtin_only(),
        &CheckSubqueries::Judged,
    );
    assert_eq!(judged, Ok(()));
}
