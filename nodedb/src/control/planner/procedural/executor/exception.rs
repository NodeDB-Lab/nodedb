// SPDX-License-Identifier: BUSL-1.1

//! Exception condition matching for procedural SQL exception handlers.
//!
//! Maps error messages to exception conditions (OTHERS, SQLSTATE, named).

use crate::control::planner::procedural::ast::ExceptionCondition;

/// Check if an exception condition matches an error message.
///
/// Matching rules:
/// - `Others` matches any error (catch-all).
/// - `SqlState(code)` matches if the error message contains the SQLSTATE code.
/// - `Named(name)` matches common named conditions against error patterns.
pub fn exception_matches(condition: &ExceptionCondition, error: &str) -> bool {
    match condition {
        ExceptionCondition::Others => true,
        ExceptionCondition::SqlState(code) => error.contains(code),
        ExceptionCondition::Named(name) => {
            let lower = error.to_lowercase();
            match name.as_str() {
                "UNIQUE_VIOLATION" => lower.contains("unique") || lower.contains("duplicate"),
                "FOREIGN_KEY_VIOLATION" => lower.contains("foreign key"),
                "CHECK_VIOLATION" => lower.contains("check constraint"),
                "NOT_NULL_VIOLATION" => {
                    lower.contains("not null") || lower.contains("null constraint")
                }
                "NO_DATA_FOUND" => {
                    lower.contains("not found")
                        || lower.contains("no data")
                        || lower.contains("no rows")
                }
                "TOO_MANY_ROWS" => {
                    lower.contains("too many rows") || lower.contains("more than one row")
                }
                "DIVISION_BY_ZERO" => lower.contains("division by zero"),
                _ => lower.contains(&name.to_lowercase()),
            }
        }
    }
}

#[cfg(test)]
#[path = "exception_tests.rs"]
mod tests;
