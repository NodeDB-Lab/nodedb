// SPDX-License-Identifier: BUSL-1.1

//! SQL literal formatting helper shared with the subquery CHECK evaluator.

/// Convert a `Value` to SQL literal text through the canonical shared implementation.
pub(super) fn value_to_sql_literal(value: &nodedb_types::Value) -> String {
    value.to_sql_literal()
}

#[cfg(test)]
#[path = "simple_tests.rs"]
mod tests;
