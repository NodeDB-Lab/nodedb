// SPDX-License-Identifier: BUSL-1.1

//! DDL-time validation for CHECK constraint expressions.
//!
//! Validation errors are the protocol-neutral [`DdlError`].

use crate::control::server::shared::ddl::result::DdlError;

use super::support::err;

/// Validate that a subquery CHECK expression uses a supported pattern.
///
/// Supported patterns:
/// - `expr IN (SELECT col FROM tbl [WHERE ...])`
/// - `expr NOT IN (SELECT col FROM tbl [WHERE ...])`
pub(super) fn validate_subquery_pattern(check_sql: &str) -> Result<(), DdlError> {
    crate::control::server::shared::check_constraint::validate_in_subquery_check(check_sql).map_err(
        |detail| {
            err(
                "0A000",
                &format!(
                    "unsupported subquery CHECK pattern. \
                     Supported: `expr IN (SELECT col FROM tbl)`, \
                     `expr NOT IN (SELECT col FROM tbl)`. \
                     Got: {check_sql}. {detail}"
                ),
            )
        },
    )
}

/// Strip `NEW.` prefix for validation parsing.
pub(super) fn strip_new_prefix_for_validation(sql: &str) -> String {
    crate::data::executor::enforcement::check_constraint::strip_new_prefix(sql)
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
