// SPDX-License-Identifier: BUSL-1.1

//! SQL handler for `SELECT pg_cancel_backend(<pid>)`.

use std::sync::Arc;

use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::{DataRowEncoder, FieldInfo, QueryResponse, Response};
use pgwire::error::PgWireResult;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::sqlstate_error;
use crate::control::server::shared::cancel_registry::CancelByUserOutcome;
use crate::control::state::SharedState;

/// Strip an ASCII prefix case-insensitively without slicing inside a
/// multi-byte UTF-8 character.
fn strip_prefix_ascii_ci<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    let head = input.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then_some(&input[prefix.len()..])
}

/// Parse `SELECT pg_cancel_backend(<pid>) [AS <alias>]` (optional trailing semicolon).
///
/// Returns `(pid, column_name)`.
pub(super) fn parse_pg_cancel_backend(sql: &str) -> Option<(i32, String)> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let after_select = strip_prefix_ascii_ci(trimmed, "select")?;
    if !after_select
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_whitespace)
    {
        return None;
    }
    let rest = after_select.trim_start();
    let after_fn = strip_prefix_ascii_ci(rest, "pg_cancel_backend")?.trim_start();
    let inner = after_fn.strip_prefix('(')?;
    let close = inner.find(')')?;
    let arg = inner[..close].trim();
    let pid = arg.parse::<i32>().ok()?;
    let tail = inner[close + 1..].trim();
    let col_name = if tail.is_empty() {
        "pg_cancel_backend".to_owned()
    } else {
        parse_optional_alias(tail)?
    };
    Some((pid, col_name))
}

/// Parse an optional trailing `[AS] <identifier>` alias.
fn parse_optional_alias(tail: &str) -> Option<String> {
    let alias_raw = match strip_prefix_ascii_ci(tail, "as") {
        Some(rest) if rest.as_bytes().first().is_some_and(u8::is_ascii_whitespace) => rest.trim(),
        _ => tail,
    };
    if let Some(quoted) = alias_raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
    {
        if quoted.is_empty() || quoted.contains('"') {
            return None;
        }
        return Some(quoted.to_owned());
    }
    let mut chars = alias_raw.chars();
    let first = chars.next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$') {
        return None;
    }
    if alias_raw.eq_ignore_ascii_case("from")
        || alias_raw.eq_ignore_ascii_case("where")
        || alias_raw.eq_ignore_ascii_case("limit")
    {
        return None;
    }
    Some(alias_raw.to_owned())
}

/// Execute `pg_cancel_backend(pid)` with RBAC (`is_superuser || owner == caller`).
pub(super) fn handle_pg_cancel_backend(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    pid: i32,
    col_name: String,
    requested: &Format,
) -> PgWireResult<Vec<Response>> {
    let outcome =
        state
            .cancel_registry
            .cancel_by_user(pid, &identity.username, identity.is_superuser());
    let cancelled = match outcome {
        CancelByUserOutcome::Cancelled => true,
        CancelByUserOutcome::NotFound => false,
        CancelByUserOutcome::PermissionDenied => {
            return Err(sqlstate_error(
                nodedb_types::error::sqlstate::INSUFFICIENT_PRIVILEGE,
                "permission denied to cancel query",
            ));
        }
    };

    let format = requested.format_for(0);
    let schema = Arc::new(vec![FieldInfo::new(
        col_name,
        None,
        None,
        Type::BOOL,
        format,
    )]);
    let mut encoder = DataRowEncoder::new(Arc::clone(&schema));
    encoder.encode_field(&cancelled)?;
    let row = encoder.take_row();
    Ok(vec![Response::Query(QueryResponse::new(
        schema,
        futures::stream::iter(vec![Ok(row)]),
    ))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pg_cancel_backend() {
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42)"),
            Some((42, "pg_cancel_backend".to_owned()))
        );
        assert_eq!(
            parse_pg_cancel_backend("  select  pg_cancel_backend( 123 ) ; "),
            Some((123, "pg_cancel_backend".to_owned()))
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42) AS c"),
            Some((42, "c".to_owned()))
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42) cancelled_ok"),
            Some((42, "cancelled_ok".to_owned()))
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42) AS \"MyCol\""),
            Some((42, "MyCol".to_owned()))
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend('x')"),
            None
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42), 1"),
            None
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(42) FROM t"),
            None
        );
        assert_eq!(parse_pg_cancel_backend("SELECT 1"), None);
        assert_eq!(parse_pg_cancel_backend("SELECTpg_cancel_backend(1)"), None);
        // Multi-byte UTF-8 characters crossing byte offsets 2, 6, and 17.
        assert_eq!(parse_pg_cancel_backend("a你好世界"), None);
        assert_eq!(
            parse_pg_cancel_backend("SELECT a你好世界你好世界你好"),
            None
        );
        assert_eq!(
            parse_pg_cancel_backend("SELECT pg_cancel_backend(1) 你"),
            None
        );
    }
}
