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

        let Some((old_val, old_str)) = old_raw.and_then(|v| state_value_text(v).map(|s| (v, s)))
        else {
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
        let Some((new_val, new_str)) = new_raw.and_then(|v| state_value_text(v).map(|s| (v, s)))
        else {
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

        // Equal canonical state (e.g. UUID case or decimal scale normalization)
        // is not a state transition.
        if old_str == new_str {
            continue;
        }

        // Find a matching transition rule.
        let matching_rule = constraint.transitions.iter().find(|r| {
            state_rule_matches(old_val, old_str.as_ref(), &r.from)
                && state_rule_matches(new_val, new_str.as_ref(), &r.to)
        });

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

fn state_value_text(value: &nodedb_types::Value) -> Option<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;
    match value {
        nodedb_types::Value::String(s)
        | nodedb_types::Value::Ulid(s)
        | nodedb_types::Value::Regex(s) => Some(Cow::Borrowed(s.as_str())),
        nodedb_types::Value::Uuid(s) => Some(Cow::Owned(
            nodedb_types::id_gen::canonical_uuid(s).unwrap_or_else(|| s.clone()),
        )),
        nodedb_types::Value::Decimal(d) => {
            Some(Cow::Owned(nodedb_types::canonical_decimal_key_text(*d)))
        }
        nodedb_types::Value::DateTime(dt) | nodedb_types::Value::NaiveDateTime(dt) => {
            Some(Cow::Owned(dt.to_iso8601()))
        }
        nodedb_types::Value::Duration(d) => Some(Cow::Owned(d.to_string())),
        nodedb_types::Value::Bytes(bytes) => Some(Cow::Owned(hex::encode(bytes))),
        _ => None,
    }
}

fn state_rule_matches(value: &nodedb_types::Value, canonical_text: &str, rule_text: &str) -> bool {
    if canonical_text == rule_text {
        return true;
    }
    match value {
        nodedb_types::Value::Decimal(_) => {
            let trimmed = rule_text.trim();
            if trimmed.is_empty() || trimmed.contains('_') {
                return false;
            }
            let parsed = if trimmed.contains(['e', 'E']) {
                rust_decimal::Decimal::from_scientific(trimmed).ok()
            } else {
                trimmed.parse::<rust_decimal::Decimal>().ok()
            };
            parsed.is_some_and(|d| nodedb_types::canonical_decimal_key_text(d) == canonical_text)
        }
        nodedb_types::Value::Uuid(_) => nodedb_types::id_gen::canonical_uuid(rule_text.trim())
            .is_some_and(|u| u == canonical_text),
        _ => false,
    }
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
