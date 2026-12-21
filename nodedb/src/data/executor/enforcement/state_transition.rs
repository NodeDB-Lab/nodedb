// SPDX-License-Identifier: BUSL-1.1

//! State transition constraint enforcement.
//!
//! On UPDATE, if a constrained column's value changes, validates that
//! `(OLD.value → NEW.value)` is in the allowed transitions list.
//! If the transition requires a role, verifies the user holds it.

use crate::bridge::envelope::ErrorCode;
use crate::control::security::catalog::StateTransitionDef;

/// Check all state transition constraints for an UPDATE operation.
///
/// `old_doc` and `new_doc` are the pre- and post-update JSON documents.
/// `user_roles` are the roles held by the authenticated user.
///
/// Returns `Ok(())` if all constraints pass, or the first violation found.
pub fn check_state_transitions(
    collection: &str,
    constraints: &[StateTransitionDef],
    old_doc: &serde_json::Value,
    new_doc: &serde_json::Value,
    user_roles: &[String],
) -> Result<(), ErrorCode> {
    let old_obj = old_doc.as_object();
    let new_obj = new_doc.as_object();

    for constraint in constraints {
        let old_raw = old_obj.and_then(|o| o.get(&constraint.column));
        let new_raw = new_obj.and_then(|o| o.get(&constraint.column));

        // Untouched column (absent in both, identical value, or null -> null).
        if old_raw == new_raw {
            continue;
        }

        let Some(old_str) = old_raw.and_then(|v| v.as_str()) else {
            return Err(ErrorCode::StateTransitionViolation {
                collection: collection.to_string(),
                detail: format!(
                    "constraint '{}': cannot transition column '{}' from non-string or null state {}",
                    constraint.name,
                    constraint.column,
                    format_raw_state(old_raw)
                ),
            });
        };
        let Some(new_str) = new_raw.and_then(|v| v.as_str()) else {
            return Err(ErrorCode::StateTransitionViolation {
                collection: collection.to_string(),
                detail: format!(
                    "constraint '{}': cannot transition column '{}' from '{}' to non-string or null state {}",
                    constraint.name,
                    constraint.column,
                    old_str,
                    format_raw_state(new_raw)
                ),
            });
        };

        // Find a matching transition rule.
        let matching_rule = constraint
            .transitions
            .iter()
            .find(|r| r.from == old_str && r.to == new_str);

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

fn format_raw_state(raw: Option<&serde_json::Value>) -> String {
    raw.map_or_else(|| "<absent>".to_string(), ToString::to_string)
}

#[cfg(test)]
#[path = "state_transition_tests.rs"]
mod tests;
