// SPDX-License-Identifier: BUSL-1.1

//! Enum-label enforcement over every statement of one request.
//!
//! Admission runs this for every transport that plans through it. The request
//! text splits into statements, and each statement is checked alone on its
//! preprocessed text, so an UPSERT and an object-literal INSERT reach the
//! check in their INSERT form.

use std::borrow::Cow;

use nodedb_sql::parser::preprocess::lex::{first_sql_word, second_sql_word};
use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::sql_split::split_sql_statements;
use crate::control::state::SharedState;

use super::statement::enforce_statement_enum_labels;

/// The request-wide inputs of [`enforce_request_checks`].
pub struct RequestChecks<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub database_id: DatabaseId,
}

/// Enforce the enum labels of every statement in `sql`.
///
/// The first violation refuses the request. A statement that is neither an
/// INSERT, an UPSERT nor an UPDATE passes.
pub fn enforce_request_checks(checks: &RequestChecks<'_>, sql: &str) -> crate::Result<()> {
    for statement in split_sql_statements(sql) {
        let text = preprocessed(&statement);
        enforce_statement_enum_labels(checks.state, checks.identity, checks.database_id, &text)?;
    }
    Ok(())
}

/// `statement` in the form the planner parses. An UPSERT reads as an INSERT,
/// and an object literal as a column list.
///
/// Only an INSERT, or an UPSERT that opens with `UPSERT INTO`, is rewritten.
/// Another statement, and a text the rewrite refuses, is checked as written.
/// The planner refuses such text itself.
fn preprocessed(statement: &str) -> Cow<'_, str> {
    let head = first_sql_word(statement).unwrap_or_default();
    let is_upsert_into = head.eq_ignore_ascii_case("UPSERT")
        && second_sql_word(statement).is_some_and(|word| word.eq_ignore_ascii_case("INTO"));
    let rewritable = head.eq_ignore_ascii_case("INSERT") || is_upsert_into;
    if !rewritable {
        return Cow::Borrowed(statement);
    }
    match nodedb_sql::parser::preprocess::preprocess(statement) {
        Ok(Some(rewritten)) => Cow::Owned(rewritten.sql),
        Ok(None) | Err(_) => Cow::Borrowed(statement),
    }
}

#[cfg(test)]
#[path = "request_tests.rs"]
mod tests;
