// SPDX-License-Identifier: BUSL-1.1

//! `AuthContext` construction, scope enrichment, and per-query `ON DENY`
//! extraction.

use nodedb_sql::parser::preprocess::lex::rfind_ascii_case_insensitive;

use crate::control::security::auth_context::{AuthContext, generate_session_id};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::SessionId;

pub use crate::control::security::scope::enrichment::enrich_auth_context_with_scopes;

/// Build an `AuthContext` from an `AuthenticatedIdentity`.
///
/// This is the centralized factory used by password, API-key, certificate,
/// and trust flows. JWT flows use the opaque verified-claims constructor so
/// unverified token fields cannot enrich authorization context.
pub fn build_auth_context(identity: &AuthenticatedIdentity) -> crate::Result<AuthContext> {
    let mut ctx = AuthContext::from_identity(identity, generate_session_id()?);
    // Stamp the per-user default database so `$auth.database_id` is available
    // for RLS predicates even before a `USE DATABASE` command.
    ctx.database_id = identity.default_database;
    Ok(ctx)
}

/// Read the `SET LOCAL nodedb.on_deny = '...'` session parameter, parsed into
/// a [`DenyMode`](crate::control::security::deny::DenyMode).
///
/// This is the one piece of `build_auth_context_with_session`'s old work that
/// [`RequestAuthScope`](crate::control::security::request_scope::RequestAuthScope)
/// cannot absorb by itself: unlike the session database (which every builder
/// call site already threads through `with_session_database`), the
/// session-level `ON DENY` override lives only in session parameters. Callers
/// pass the result to `RequestAuthScopeBuilder::with_on_deny` instead of
/// mutating an `AuthContext` field directly.
pub fn session_on_deny_override(
    sessions: &crate::control::server::shared::session::SessionStore,
    session_id: impl Into<SessionId>,
) -> Option<crate::control::security::deny::DenyMode> {
    let on_deny_val = sessions.get_parameter(session_id, "nodedb.on_deny")?;
    crate::control::security::deny::parse_on_deny(&[&on_deny_val]).ok()
}

/// Extract a per-query `ON DENY` clause from SQL and apply it to the auth context.
///
/// Parses: `SELECT ... ON DENY ERROR 'CODE' MESSAGE '...'`
/// Strips the `ON DENY` clause from the SQL and sets `auth_ctx.on_deny_override`.
/// Returns the cleaned SQL slice without allocating.
pub fn extract_and_apply_on_deny<'a>(
    sql: &'a str,
    auth_ctx: &mut crate::control::security::auth_context::AuthContext,
) -> &'a str {
    let (clean_sql, mode) = extract_on_deny(sql);
    if let Some(mode) = mode {
        auth_ctx.on_deny_override = Some(mode);
    }
    clean_sql
}

/// Extract a per-query `ON DENY` clause from SQL without an `AuthContext` to
/// mutate.
///
/// Parses: `SELECT ... ON DENY ERROR 'CODE' MESSAGE '...'`
/// Returns a subslice of `sql` with the clause stripped (or `sql` verbatim if
/// none was found or parseable) alongside the parsed override, if any. Callers
/// that hold a
/// [`RequestAuthScope`](crate::control::security::request_scope::RequestAuthScope)
/// rather than a mutable `AuthContext` apply the override via
/// `RequestAuthScope::with_on_deny_override` instead of mutating a field
/// directly.
pub fn extract_on_deny(sql: &str) -> (&str, Option<crate::control::security::deny::DenyMode>) {
    // Only strip ON DENY from SELECT/WITH queries (not CREATE RLS POLICY).
    // Check prefix first so non-SELECT statements skip the reverse scan.
    let trimmed = sql.trim_start();
    if !trimmed
        .get(.."select".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("select"))
        && !trimmed
            .get(.."with".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("with"))
    {
        return (sql, None);
    }

    let Some(idx) = rfind_ascii_case_insensitive(sql, "on deny ") else {
        return (sql, None);
    };

    // An `on deny` inside a comment is text, not the clause: cutting there
    // would drop the rest of the statement.
    let line_start = sql[..idx].rfind('\n').map_or(0, |i| i + 1);
    let in_line_comment = sql[line_start..idx].contains("--");
    let in_block_comment = match (sql[..idx].rfind("/*"), sql[..idx].rfind("*/")) {
        (Some(open), Some(close)) => open > close,
        (Some(_), None) => true,
        _ => false,
    };
    if in_line_comment || in_block_comment {
        return (sql, None);
    }

    let on_deny_part = &sql[idx + "on deny ".len()..];
    let parts: Vec<&str> = on_deny_part.split_whitespace().collect();
    match crate::control::security::deny::parse_on_deny(&parts) {
        Ok(mode) => (sql[..idx].trim_end(), Some(mode)),
        Err(_) => (sql, None),
    }
}

/// [`extract_on_deny`] followed by applying the extracted override (if any)
/// to `scope`. Per-query `ON DENY` always wins over any header- or
/// session-level override already baked into `scope`, since it is applied
/// last, after `scope` was built.
///
/// Returns the cleaned SQL slice alongside the (possibly overridden) scope.
pub fn apply_per_query_on_deny<'a, 'b>(
    sql: &'a str,
    scope: crate::control::security::request_scope::RequestAuthScope<'b>,
) -> (
    &'a str,
    crate::control::security::request_scope::RequestAuthScope<'b>,
) {
    let (clean_sql, mode) = extract_on_deny(sql);
    let scope = match mode {
        Some(mode) => scope.with_on_deny_override(Some(mode)),
        None => scope,
    };
    (clean_sql, scope)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::deny::DenyMode;

    #[test]
    fn an_on_deny_inside_a_comment_is_not_the_clause() {
        for sql in [
            "SELECT * FROM accounts -- on deny silent\nWHERE id = 7",
            "SELECT * FROM accounts /* on deny silent */ WHERE id = 7",
            "SELECT * FROM accounts WHERE id = 7 -- on deny error 'X' message 'm'",
        ] {
            let (clean, mode) = extract_on_deny(sql);
            assert!(std::ptr::eq(clean, sql), "{sql}");
            assert!(mode.is_none(), "{sql}");
        }
    }

    #[test]
    fn extract_on_deny_plain_select_is_zero_copy() {
        let sql = "SELECT id, name FROM users WHERE active = true";
        let (clean, mode) = extract_on_deny(sql);
        assert!(std::ptr::eq(clean, sql));
        assert!(mode.is_none());
    }

    #[test]
    fn extract_on_deny_silent_strips_clause_zero_copy() {
        let sql = "SELECT * FROM users ON DENY SILENT";
        let (clean, mode) = extract_on_deny(sql);
        assert_eq!(clean, "SELECT * FROM users");
        assert!(std::ptr::eq(clean.as_ptr(), sql.as_ptr()));
        assert_eq!(mode, Some(DenyMode::Silent));
    }

    #[test]
    fn extract_on_deny_error_parses_code_and_message() {
        let sql = "  with cte as (select 1) select * from cte on deny error 'INSUFFICIENT_SCOPE' message 'denied'";
        let (clean, mode) = extract_on_deny(sql);
        assert_eq!(clean, "  with cte as (select 1) select * from cte");
        assert!(std::ptr::eq(clean.as_ptr(), sql.as_ptr()));
        match mode {
            Some(DenyMode::Error(err)) => {
                assert_eq!(err.code, "INSUFFICIENT_SCOPE");
                assert_eq!(err.message, "denied");
                assert!(err.detail.is_none());
            }
            other => panic!("expected DenyMode::Error, got {other:?}"),
        }
    }

    #[test]
    fn extract_on_deny_skips_non_select_statements() {
        let create_policy = "CREATE RLS POLICY read_own ON users FOR READ USING (user_id = $auth.id) ON DENY ERROR 'RLS_READ_DENIED' MESSAGE 'denied'";
        let (clean_policy, mode_policy) = extract_on_deny(create_policy);
        assert!(std::ptr::eq(clean_policy, create_policy));
        assert!(mode_policy.is_none());

        let insert = "INSERT INTO logs (msg) VALUES ('ON DENY SILENT')";
        let (clean_insert, mode_insert) = extract_on_deny(insert);
        assert!(std::ptr::eq(clean_insert, insert));
        assert!(mode_insert.is_none());
    }

    #[test]
    fn extract_on_deny_invalid_clause_falls_back_zero_copy() {
        let sql = "SELECT * FROM users ON DENY UNKNOWN_MODE";
        let (clean, mode) = extract_on_deny(sql);
        assert!(std::ptr::eq(clean, sql));
        assert!(mode.is_none());
    }
}
