// SPDX-License-Identifier: BUSL-1.1

//! DDL-time validation for CHECK constraint expressions.
//!
//! Validation errors are the protocol-neutral [`DdlError`].

use crate::control::server::shared::check_constraint::lower_subquery_check;
use crate::control::server::shared::ddl::result::DdlError;

use super::support::err;

/// Whether `check_sql` holds a subquery. A subquery no write can judge is
/// refused with `0A000`.
///
/// Supported patterns:
/// - `operand IN (SELECT expr FROM collection [WHERE ...])`
/// - `operand NOT IN (SELECT expr FROM collection [WHERE ...])`
pub(super) fn holds_subquery(check_sql: &str) -> Result<bool, DdlError> {
    lower_subquery_check(check_sql)
        .map(|lowered| lowered.is_some())
        .map_err(|detail| {
            err(
                "0A000",
                &format!(
                    "CHECK ({check_sql}) is not supported: {detail}. Supported: NEW.field \
                     [NOT] IN (SELECT column FROM collection [WHERE ...])"
                ),
            )
        })
}

/// Strip `NEW.` prefix for validation parsing.
pub(super) fn strip_new_prefix_for_validation(sql: &str) -> String {
    crate::data::executor::enforcement::check_constraint::strip_new_prefix(sql)
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
