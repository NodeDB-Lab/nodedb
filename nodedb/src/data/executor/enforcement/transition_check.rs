// SPDX-License-Identifier: BUSL-1.1

//! Transition check predicate enforcement.
//!
//! Evaluates predicates with `OLD.*` and `NEW.*` column access on UPDATE.
//! If any predicate returns FALSE, the UPDATE is rejected.
//! Not evaluated on INSERT — only CHECK constraints apply to inserts.

use nodedb_query::{Edge, Truth};

use crate::bridge::envelope::ErrorCode;
use crate::control::security::catalog::TransitionCheckDef;

/// Check all transition check predicates for an UPDATE operation on typed rows.
///
/// `old_doc` and `new_doc` keep each column's stored `nodedb_types::Value`
/// (`Decimal`, `NaiveDateTime`, `DateTime`, `Duration`, `Uuid`, `Bytes`), so
/// comparisons and arithmetic use typed semantics rather than JSON strings.
/// Each predicate is evaluated via `SqlExpr::eval_with_old()`, which resolves
/// `Column(name)` against `new_doc` and `OldColumn(name)` against `old_doc`.
///
/// Returns `Ok(())` if all predicates pass, or the first violation found.
pub fn check_transition_predicates_value(
    collection: &str,
    checks: &[TransitionCheckDef],
    old_doc: &nodedb_types::Value,
    new_doc: &nodedb_types::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<(), ErrorCode> {
    for check in checks {
        // An evaluation error inside the predicate is neither a PASS nor an
        // ordinary FAIL. It surfaces under its own SQLSTATE (22012 for a
        // division by zero, 42883 for an unknown function), matching
        // generated columns / materialized-sum enforcement and Postgres,
        // rather than under this check's own 23xxx violation code.
        let result = check
            .predicate
            .eval_with_old(new_doc, old_doc, crs)
            .map_err(ErrorCode::from)?;
        let truth = match result {
            nodedb_types::Value::Integer(n) => Truth::from_bool(n != 0),
            ref other => Truth::from_value(other).unwrap_or(Truth::False),
        };
        if !Edge::TransitionCheck.admits(truth) {
            return Err(ErrorCode::TransitionCheckViolation {
                collection: collection.to_string(),
                detail: format!("transition check '{}' predicate failed", check.name),
            });
        }
    }
    Ok(())
}

/// Check all transition check predicates for an UPDATE operation on JSON rows.
pub fn check_transition_predicates(
    collection: &str,
    checks: &[TransitionCheckDef],
    old_doc: &serde_json::Value,
    new_doc: &serde_json::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<(), ErrorCode> {
    let old_val = nodedb_types::Value::from(old_doc.clone());
    let new_val = nodedb_types::Value::from(new_doc.clone());
    check_transition_predicates_value(collection, checks, &old_val, &new_val, crs)
}

#[cfg(test)]
#[path = "transition_check_tests.rs"]
mod tests;
