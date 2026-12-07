// SPDX-License-Identifier: BUSL-1.1

//! SQL-level `PREPARE` / `EXECUTE` / `DEALLOCATE` handling.
//!
//! Shares the unified per-session prepared-statement namespace in
//! [`SessionStore`] with the extended-query protocol (`Parse` / `Bind` /
//! `Describe` / `Execute` / `Close`).
//!
//! Syntax:
//!   PREPARE name [(type, ...)] AS query
//!   EXECUTE name [(value, ...)]
//!   DEALLOCATE [PREPARE] name
//!   DEALLOCATE [PREPARE] ALL

use std::sync::Arc;

use pgwire::api::portal::Format;
use pgwire::api::results::{Response, Tag};
use pgwire::api::stmt::StoredStatement;
use pgwire::api::store::Entry;
use pgwire::error::{PgWireError, PgWireResult};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::sqlstate_error;
use crate::control::server::shared::session::SessionId;
use crate::control::server::shared::sql::placeholder::{
    placeholder_ranges, rewrite_sql_placeholders,
};

use super::core::NodeDbPgHandler;
use super::prepared::parser::build_parsed_statement;
use super::sql_prepared_parse::{
    DeallocateTarget, parse_deallocate_statement, parse_execute_statement, parse_prepare_statement,
};
use super::sql_prepared_types::resolve_prepare_param_types;

impl NodeDbPgHandler {
    /// Handle `PREPARE name [(type, ...)] AS query`.
    pub(super) async fn handle_prepare(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        let (name, param_type_names, body_sql) = parse_prepare_statement(sql)?;
        let client_param_types = resolve_prepare_param_types(&param_type_names)?;

        if self.sessions.contains_named_prepared(session_id, &name) {
            return Err(sqlstate_error(
                "42P05",
                &format!("prepared statement \"{name}\" already exists"),
            ));
        }

        let parsed = build_parsed_statement(
            &self.state,
            &self.sessions,
            session_id,
            identity,
            &body_sql,
            &client_param_types,
        )
        .await?;

        let stored = StoredStatement::new(name.clone(), parsed, client_param_types);
        self.sessions
            .put_named_prepared(session_id, name, Entry::Value(Arc::new(stored)))
            .map_err(|e| sqlstate_error(e.sqlstate(), &e.to_string()))?;

        Ok(vec![Response::Execution(Tag::new("PREPARE"))])
    }

    /// Handle `EXECUTE name [(value, ...)]`.
    ///
    /// Retrieves the prepared statement from the unified session namespace
    /// (created via either SQL `PREPARE` or protocol `Parse`), validates
    /// parameter count, substitutes SQL argument expressions, and executes
    /// through the standard pipeline.
    ///
    /// Uses `Box::pin` because this creates async recursion:
    /// `execute_sql` → `handle_execute` → `execute_sql` (with the substituted body).
    /// `parse_prepare_statement` forbids wrapping `PREPARE`/`EXECUTE`/`DEALLOCATE`,
    /// so recursion terminates in one level.
    pub(super) fn handle_execute<'a>(
        &'a self,
        identity: &'a AuthenticatedIdentity,
        session_id: SessionId,
        sql: &'a str,
        requested: &'a Format,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = PgWireResult<Vec<Response>>> + Send + 'a>>
    {
        Box::pin(async move {
            let (name, param_values) = parse_execute_statement(sql)?;

            let entry = self
                .sessions
                .get_named_prepared(session_id, &name)
                .ok_or_else(|| {
                    sqlstate_error(
                        "26000",
                        &format!("prepared statement \"{name}\" does not exist"),
                    )
                })?;

            let stored = match entry {
                Entry::Value(stored) => stored,
                Entry::Empty => {
                    if !param_values.is_empty() {
                        return Err(PgWireError::UserError(Box::new(
                            pgwire::error::ErrorInfo::new(
                                "ERROR".to_owned(),
                                "08P01".to_owned(),
                                format!(
                                    "wrong number of parameters for prepared statement \"{name}\": \
                                     expected 0, got {}",
                                    param_values.len()
                                ),
                            ),
                        )));
                    }
                    return Ok(vec![Response::EmptyQuery]);
                }
            };

            let stmt = &stored.statement;
            let expected_count = count_placeholders(&stmt.sql).max(stored.parameter_types.len());
            if param_values.len() != expected_count {
                return Err(PgWireError::UserError(Box::new(
                    pgwire::error::ErrorInfo::new(
                        "ERROR".to_owned(),
                        "08P01".to_owned(),
                        format!(
                            "wrong number of parameters for prepared statement \"{name}\": \
                             expected {expected_count}, got {}",
                            param_values.len()
                        ),
                    ),
                )));
            }

            let final_sql = substitute_sql_params(&stmt.sql, &param_values);
            self.execute_sql(identity, session_id, &final_sql, requested)
                .await
        })
    }

    /// Handle `DEALLOCATE [PREPARE] name` or `DEALLOCATE [PREPARE] ALL`.
    pub(super) fn handle_deallocate(
        &self,
        session_id: SessionId,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        match parse_deallocate_statement(sql)? {
            DeallocateTarget::All => {
                self.sessions.deallocate_all_prepared(session_id);
                Ok(vec![Response::Execution(Tag::new("DEALLOCATE ALL"))])
            }
            DeallocateTarget::Named(name) => {
                if !self.sessions.deallocate_prepared(session_id, &name) {
                    return Err(sqlstate_error(
                        "26000",
                        &format!("prepared statement \"{name}\" does not exist"),
                    ));
                }
                Ok(vec![Response::Execution(Tag::new("DEALLOCATE"))])
            }
        }
    }
}

/// Count the highest `$N` placeholder index in SQL.
fn count_placeholders(sql: &str) -> usize {
    let mut max_idx = 0usize;
    for (_, _, idx) in placeholder_ranges(sql) {
        if idx > max_idx {
            max_idx = idx;
        }
    }
    max_idx
}

/// Substitute `$1`, `$2`, ... in SQL with the parsed SQL argument expressions.
fn substitute_sql_params(sql: &str, values: &[String]) -> String {
    if values.is_empty() {
        return sql.to_owned();
    }

    let replacements: Vec<String> = values
        .iter()
        .map(|arg| {
            let trimmed = arg.trim();
            if is_simple_sql_atom(trimmed) {
                trimmed.to_owned()
            } else {
                format!("({trimmed})")
            }
        })
        .collect();

    rewrite_sql_placeholders(sql, &replacements)
}

fn is_simple_sql_atom(s: &str) -> bool {
    if s.eq_ignore_ascii_case("NULL")
        || s.eq_ignore_ascii_case("TRUE")
        || s.eq_ignore_ascii_case("FALSE")
    {
        return true;
    }
    if is_finite_number_literal(s) {
        return true;
    }
    if is_single_quoted_literal_only(s) {
        return true;
    }
    if s.get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ARRAY"))
        && s.as_bytes().get(5) == Some(&b'[')
        && s.ends_with(']')
    {
        return true;
    }
    false
}

fn is_finite_number_literal(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
        && s.parse::<f64>().is_ok_and(f64::is_finite)
}

fn is_single_quoted_literal_only(s: &str) -> bool {
    let body = if let Some(rest) = s.strip_prefix("E'").or_else(|| s.strip_prefix("e'")) {
        rest
    } else if let Some(rest) = s.strip_prefix('\'') {
        rest
    } else {
        return false;
    };
    let escape_backslash = s.starts_with("E'") || s.starts_with("e'");
    let mut chars = body.chars();
    while let Some(ch) = chars.next() {
        if escape_backslash && ch == '\\' {
            if chars.next().is_none() {
                return false;
            }
        } else if ch == '\'' {
            if chars.as_str().starts_with('\'') {
                chars.next();
            } else {
                return chars.as_str().is_empty();
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_placeholders_basic() {
        assert_eq!(count_placeholders("SELECT $1, $2, $3"), 3);
        assert_eq!(count_placeholders("SELECT 1"), 0);
        assert_eq!(count_placeholders("WHERE id = $1 AND name = $1"), 1);
        assert_eq!(count_placeholders("$10 $2"), 10);
        assert_eq!(count_placeholders("SELECT '$1', $2 -- $3"), 2);
    }

    #[test]
    fn count_placeholders_bounded_against_absurd_index() {
        assert_eq!(count_placeholders("SELECT $99999999999999"), 0);
        assert_eq!(count_placeholders("SELECT $65536"), 0);
        assert_eq!(count_placeholders("SELECT $65535"), 65535);
    }

    #[test]
    fn substitute_params_preserves_literal_types_and_quoting() {
        let sql = "SELECT * FROM users WHERE id = $1 AND name = $2 AND note = $3";
        let values = vec![
            "42".to_string(),
            "'42'".to_string(),
            "'it''s NULL'".to_string(),
        ];
        assert_eq!(
            substitute_sql_params(sql, &values),
            "SELECT * FROM users WHERE id = 42 AND name = '42' AND note = 'it''s NULL'"
        );
    }

    #[test]
    fn substitute_null_and_quoted_null() {
        let sql = "INSERT INTO t (a, b) VALUES ($1, $2)";
        let values = vec!["NULL".to_string(), "'NULL'".to_string()];
        assert_eq!(
            substitute_sql_params(sql, &values),
            "INSERT INTO t (a, b) VALUES (NULL, 'NULL')"
        );
    }

    #[test]
    fn substitute_complex_expression_parenthesized() {
        let sql = "SELECT 10 * $1";
        let values = vec!["1 + 2".to_string()];
        assert_eq!(substitute_sql_params(sql, &values), "SELECT 10 * (1 + 2)");
    }

    #[test]
    fn substitute_params_skips_literals_and_comments() {
        let sql = "SELECT '$1' AS literal, col FROM t WHERE id = $1 -- $1";
        let values = vec!["42".to_string()];
        assert_eq!(
            substitute_sql_params(sql, &values),
            "SELECT '$1' AS literal, col FROM t WHERE id = 42 -- $1"
        );
    }
}
