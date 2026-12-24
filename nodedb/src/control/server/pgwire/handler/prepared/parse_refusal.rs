// SPDX-License-Identifier: BUSL-1.1

//! Which planning errors a Parse message reports.
//!
//! PostgreSQL runs parse analysis at Parse. A statement that names an
//! unknown relation, column or function fails there with its SQLSTATE, so a
//! driver's prepare fails. Planning and execution errors, such as a division
//! by zero folded from constants, surface at Bind or Execute.
//!
//! Parse plans the statement with every `$N` replaced by the text `NULL`.
//! Execute binds the client's values into the parsed statement instead. So
//! with placeholders, Parse plans a different statement than Execute does.
//! It reports only the errors no value can change: an unknown table, column
//! or function, an ambiguous column, a column outside GROUP BY, and DISTINCT
//! ON keys that do not match the leftmost ORDER BY keys. Every
//! other error can come from the substituted `NULL`. Examples are a `LIMIT`
//! or a function argument that must be a literal value, or a type check
//! against the placeholder. Those errors defer to Execute, which plans with
//! the bound values.

use nodedb_types::error::sqlstate;
use pgwire::error::PgWireResult;

use crate::control::server::pgwire::types::sqlstate_error;
use crate::control::server::shared::sql_split::split_sql_statements;

/// SQLSTATE class `42`: syntax error or access rule violation.
const SYNTAX_OR_ACCESS_CLASS: &str = "42";

/// Reject a multi-command extended-query `Parse` with `42601`, matching
/// PostgreSQL before planning or dispatch runs.
pub(in crate::control::server::pgwire::handler) fn reject_multi_statement(
    sql: &str,
) -> PgWireResult<()> {
    if split_sql_statements(sql).len() > 1 {
        return Err(sqlstate_error(
            sqlstate::SYNTAX_ERROR,
            "cannot insert multiple commands into a prepared statement",
        ));
    }
    Ok(())
}

/// Whether a Parse reports the planning error with SQLSTATE `state`.
///
/// `has_placeholders` says whether the statement text holds a `$N`.
///
/// A statement without placeholders plans at Parse exactly as Execute plans
/// it, so a class-`42` error and `0A000` (feature not supported) report at
/// Parse. Three kinds defer to Execute, as PostgreSQL does:
/// - `42501` (insufficient privilege): Execute checks privileges under the
///   session's adopted authorization, which Parse does not hold.
/// - A data error of class `22`: it comes from evaluating a value. PostgreSQL
///   folds `1 / 0` while planning, after Parse, and raises `22012` there.
/// - A retryable error of class `40`: Execute retries the statement.
pub(super) fn reported_at_parse(state: &str, has_placeholders: bool) -> bool {
    if has_placeholders {
        return matches!(
            state,
            sqlstate::UNDEFINED_TABLE
                | sqlstate::UNDEFINED_COLUMN
                | sqlstate::AMBIGUOUS_COLUMN
                | sqlstate::UNDEFINED_FUNCTION
                | sqlstate::GROUPING_ERROR
                | sqlstate::INVALID_COLUMN_REFERENCE
                | sqlstate::WINDOWING_ERROR
        );
    }
    if state == sqlstate::INSUFFICIENT_PRIVILEGE {
        return false;
    }
    state.starts_with(SYNTAX_OR_ACCESS_CLASS) || state == sqlstate::FEATURE_NOT_SUPPORTED
}

#[cfg(test)]
#[path = "parse_refusal_tests.rs"]
mod tests;
