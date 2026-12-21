// SPDX-License-Identifier: BUSL-1.1

//! Plan-time verdicts for comparisons that name no document field.
//!
//! `$auth.username = 'alice'` compares a session value with a literal. Its
//! answer is the same for every row the statement touches, so substitution
//! decides it once and lowers it to a match-all or deny filter. A row filter
//! here would read some document field in place of the session value, and a
//! writer controls the fields of the row it writes.

use std::collections::HashMap;

use nodedb_query::Truth;
use nodedb_types::Value;

use super::filters::compare_filter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::predicate::{CompareOp, PredicateValue};

/// The key the left operand sits under while the comparison evaluates. It is
/// never a document field: the operands are the only values in scope.
const OPERAND: &str = "operand";

/// Three-valued SQL result of `left <op> right` for this session.
///
/// Uses the comparison rules a row filter applies, so `'5' = 5` and `LIKE`
/// decide as they do on a stored row. `None` when either side is a document
/// field or a session reference the session cannot resolve: the caller
/// denies, as it does for every unresolved reference. An evaluation error
/// decides `Truth::False`.
pub fn compare_values(
    left: &PredicateValue,
    op: CompareOp,
    right: &PredicateValue,
    auth: &AuthContext,
) -> Option<Truth> {
    if matches!(left, PredicateValue::Field(_)) || matches!(right, PredicateValue::Field(_)) {
        return None;
    }
    let left = left.resolve_scan_value(auth)?;
    let right = right.resolve_scan_value(auth)?;
    let filter = compare_filter(OPERAND, op.as_filter_op(), right);
    let operands = Value::Object(HashMap::from([(OPERAND.to_string(), left)]));
    Some(
        filter
            .eval_truth(&operands, &nodedb_crs::CrsContext::builtin_only())
            .unwrap_or(Truth::False),
    )
}

#[cfg(test)]
#[path = "verdict_tests.rs"]
mod tests;
