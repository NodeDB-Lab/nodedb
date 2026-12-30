use super::*;
use crate::control::security::catalog::TransitionRule;
use nodedb_types::Value;

fn row(v: serde_json::Value) -> Value {
    Value::from(v)
}

fn invoice_constraint() -> StateTransitionDef {
    StateTransitionDef {
        name: "status_flow".into(),
        column: "status".into(),
        transitions: vec![
            TransitionRule {
                from: "draft".into(),
                to: "submitted".into(),
                required_role: None,
            },
            TransitionRule {
                from: "draft".into(),
                to: "cancelled".into(),
                required_role: None,
            },
            TransitionRule {
                from: "submitted".into(),
                to: "approved".into(),
                required_role: Some("manager".into()),
            },
            TransitionRule {
                from: "submitted".into(),
                to: "draft".into(),
                required_role: None,
            },
            TransitionRule {
                from: "approved".into(),
                to: "posted".into(),
                required_role: Some("accountant".into()),
            },
            TransitionRule {
                from: "posted".into(),
                to: "voided".into(),
                required_role: Some("controller".into()),
            },
        ],
    }
}

#[test]
fn allowed_transition_no_role() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "draft"}));
    let new = row(serde_json::json!({"status": "submitted"}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_ok());
}

#[test]
fn disallowed_transition() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "draft"}));
    let new = row(serde_json::json!({"status": "posted"}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_err());
}

#[test]
fn role_guarded_with_role() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "submitted"}));
    let new = row(serde_json::json!({"status": "approved"}));
    let roles = vec!["manager".to_string()];
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &roles).is_ok());
}

#[test]
fn role_guarded_without_role() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "submitted"}));
    let new = row(serde_json::json!({"status": "approved"}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_err());
}

#[test]
fn role_guarded_wrong_role() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "submitted"}));
    let new = row(serde_json::json!({"status": "approved"}));
    let roles = vec!["clerk".to_string()];
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &roles).is_err());
}

#[test]
fn no_change_passes() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "draft"}));
    let new = row(serde_json::json!({"status": "draft"}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_ok());
}

#[test]
fn missing_column_passes() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"amount": 100}));
    let new = row(serde_json::json!({"amount": 200}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_ok());
}

#[test]
fn empty_constraints_passes() {
    let old = row(serde_json::json!({"status": "draft"}));
    let new = row(serde_json::json!({"status": "anything"}));
    assert!(check_state_transitions_value("invoices", &[], &old, &new, &[]).is_ok());
}

#[test]
fn untouched_null_column_passes_partial_update() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": null, "amount": 100}));
    let new = row(serde_json::json!({"status": null, "amount": 200}));
    assert!(check_state_transitions_value("invoices", &[c], &old, &new, &[]).is_ok());
}

#[test]
fn setting_null_or_removing_constrained_column_is_rejected() {
    let c = invoice_constraint();
    let old = row(serde_json::json!({"status": "submitted"}));
    let to_null = row(serde_json::json!({"status": null}));
    let to_absent = row(serde_json::json!({"amount": 200}));

    assert!(matches!(
        check_state_transitions_value("invoices", std::slice::from_ref(&c), &old, &to_null, &[]),
        Err(ErrorCode::StateTransitionViolation { .. })
    ));
    assert!(matches!(
        check_state_transitions_value("invoices", &[c], &old, &to_absent, &[]),
        Err(ErrorCode::StateTransitionViolation { .. })
    ));
}

#[test]
fn transitioning_from_null_or_absent_or_non_string_is_rejected() {
    let c = invoice_constraint();
    for (old, new) in [
        (
            row(serde_json::json!({"status": null})),
            row(serde_json::json!({"status": "submitted"})),
        ),
        (
            row(serde_json::json!({"amount": 10})),
            row(serde_json::json!({"status": "draft"})),
        ),
        (
            row(serde_json::json!({"status": 1})),
            row(serde_json::json!({"status": "submitted"})),
        ),
        (
            row(serde_json::json!({"status": "draft"})),
            row(serde_json::json!({"status": 2})),
        ),
        (
            row(serde_json::json!({"status": true})),
            row(serde_json::json!({"status": "cancelled"})),
        ),
    ] {
        assert!(
            matches!(
                check_state_transitions_value(
                    "invoices",
                    std::slice::from_ref(&c),
                    &old,
                    &new,
                    &[]
                ),
                Err(ErrorCode::StateTransitionViolation { .. })
            ),
            "transition from {old:?} to {new:?} must be rejected"
        );
    }
}

#[test]
fn decimal_and_uuid_state_transitions_match_canonical_values() {
    let dec_constraint = StateTransitionDef {
        name: "stage_flow".into(),
        column: "stage".into(),
        transitions: vec![
            TransitionRule {
                from: "0".into(),
                to: "1.00".into(),
                required_role: None,
            },
            TransitionRule {
                from: "1".into(),
                to: "2".into(),
                required_role: None,
            },
        ],
    };
    let obj = |col: &str, v: Value| Value::Object([(col.to_string(), v)].into());
    let dec = |s: &str| Value::Decimal(s.parse().expect("decimal"));

    assert!(
        check_state_transitions_value(
            "orders",
            std::slice::from_ref(&dec_constraint),
            &obj("stage", dec("-0.00")),
            &obj("stage", dec("1.0")),
            &[],
        )
        .is_ok()
    );
    assert!(
        check_state_transitions_value(
            "orders",
            std::slice::from_ref(&dec_constraint),
            &obj("stage", dec("1.00")),
            &obj("stage", dec("2.00")),
            &[],
        )
        .is_ok()
    );
    assert!(
        check_state_transitions_value(
            "orders",
            &[dec_constraint],
            &obj("stage", dec("0.00")),
            &obj("stage", dec("2.00")),
            &[],
        )
        .is_err()
    );

    let uuid_a_upper = "550E8400-E29B-41D4-A716-446655440000";
    let uuid_a_lower = "550e8400-e29b-41d4-a716-446655440000";
    let uuid_b_lower = "660e8400-e29b-41d4-a716-446655440000";
    let uuid_constraint = StateTransitionDef {
        name: "uuid_flow".into(),
        column: "state_id".into(),
        transitions: vec![TransitionRule {
            from: uuid_a_upper.into(),
            to: uuid_b_lower.into(),
            required_role: None,
        }],
    };
    // Case-only change is a no-op.
    assert!(
        check_state_transitions_value(
            "orders",
            std::slice::from_ref(&uuid_constraint),
            &obj("state_id", Value::Uuid(uuid_a_upper.into())),
            &obj("state_id", Value::Uuid(uuid_a_lower.into())),
            &[],
        )
        .is_ok()
    );
    // Lowercase stored UUID matches uppercase rule text.
    assert!(
        check_state_transitions_value(
            "orders",
            &[uuid_constraint],
            &obj("state_id", Value::Uuid(uuid_a_lower.into())),
            &obj("state_id", Value::Uuid(uuid_b_lower.into())),
            &[],
        )
        .is_ok()
    );
}
