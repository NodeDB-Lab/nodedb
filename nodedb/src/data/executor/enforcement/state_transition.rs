// SPDX-License-Identifier: BUSL-1.1

//! State transition constraint enforcement.
//!
//! On UPDATE, if a constrained column's value changes, validates that
//! `(OLD.value → NEW.value)` is in the allowed transitions list.
//! If the transition requires a role, verifies the user holds it.

use crate::bridge::envelope::ErrorCode;
use crate::control::security::catalog::StateTransitionDef;

/// Check all state transition constraints for an UPDATE operation on typed rows.
pub fn check_state_transitions_value(
    collection: &str,
    constraints: &[StateTransitionDef],
    old_doc: &nodedb_types::Value,
    new_doc: &nodedb_types::Value,
    user_roles: &[String],
) -> Result<(), ErrorCode> {
    let old_obj = match old_doc {
        nodedb_types::Value::Object(map) => Some(map),
        _ => None,
    };
    let new_obj = match new_doc {
        nodedb_types::Value::Object(map) => Some(map),
        _ => None,
    };

    for constraint in constraints {
        let old_raw = old_obj.and_then(|o| o.get(&constraint.column));
        let new_raw = new_obj.and_then(|o| o.get(&constraint.column));

        // Untouched column (absent in both, identical value, or null -> null).
        if old_raw == new_raw {
            continue;
        }

        let Some(nodedb_types::Value::String(old_str)) = old_raw else {
            return Err(ErrorCode::StateTransitionViolation {
                collection: collection.to_string(),
                detail: format!(
                    "constraint '{}': cannot transition column '{}' from non-string or null state {}",
                    constraint.name,
                    constraint.column,
                    format_raw_state_value(old_raw)
                ),
            });
        };
        let Some(nodedb_types::Value::String(new_str)) = new_raw else {
            return Err(ErrorCode::StateTransitionViolation {
                collection: collection.to_string(),
                detail: format!(
                    "constraint '{}': cannot transition column '{}' from '{}' to non-string or null state {}",
                    constraint.name,
                    constraint.column,
                    old_str,
                    format_raw_state_value(new_raw)
                ),
            });
        };

        // Find a matching transition rule.
        let matching_rule = constraint
            .transitions
            .iter()
            .find(|r| r.from == *old_str && r.to == *new_str);

        match matching_rule {
            None => {
                return Err(ErrorCode::StateTransitionViolation {
                    collection: collection.to_string(),
                    detail: format!(
                        "constraint '{}': transition '{}' → '{}' not allowed on column '{}'",
                        constraint.name, old_str, new_str, constraint.column
                    ),
                });
            }
            Some(rule) => {
                // Check role guard if present.
                if let Some(ref required_role) = rule.required_role
                    && !user_roles
                        .iter()
                        .any(|r| r.eq_ignore_ascii_case(required_role))
                {
                    return Err(ErrorCode::StateTransitionViolation {
                        collection: collection.to_string(),
                        detail: format!(
                            "constraint '{}': transition '{}' → '{}' requires role '{}'",
                            constraint.name, old_str, new_str, required_role
                        ),
                    });
                }
            }
        }
    }

    Ok(())
}

/// Check all state transition constraints for an UPDATE operation on JSON rows.
pub fn check_state_transitions(
    collection: &str,
    constraints: &[StateTransitionDef],
    old_doc: &serde_json::Value,
    new_doc: &serde_json::Value,
    user_roles: &[String],
) -> Result<(), ErrorCode> {
    let old_val = nodedb_types::Value::from(old_doc.clone());
    let new_val = nodedb_types::Value::from(new_doc.clone());
    check_state_transitions_value(collection, constraints, &old_val, &new_val, user_roles)
}

fn format_raw_state_value(raw: Option<&nodedb_types::Value>) -> String {
    raw.map_or_else(
        || "<absent>".to_string(),
        |v| serde_json::Value::from(v.clone()).to_string(),
    )
}

#[cfg(test)]
#[path = "state_transition_tests.rs"]
mod tests;
