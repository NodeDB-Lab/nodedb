// SPDX-License-Identifier: BUSL-1.1

//! Argument parsing of `SELECT KV_*(...)` and its sibling functions.

use super::super::super::result::DdlError;
use super::dispatch::ddl_err;

/// Parse function arguments from `SELECT FUNC_NAME(arg1, arg2, ...)`.
///
/// Handles quoted strings with commas inside them.
pub(crate) fn parse_function_args(sql: &str, _func_name: &str) -> Result<Vec<String>, DdlError> {
    let start = sql
        .find('(')
        .ok_or_else(|| ddl_err("42601", "expected '(' in function call"))?;
    let end = sql
        .rfind(')')
        .ok_or_else(|| ddl_err("42601", "expected ')' in function call"))?;
    if start >= end {
        return Ok(Vec::new());
    }

    let inner = &sql[start + 1..end];
    Ok(split_args(inner))
}

/// Split comma-separated arguments, respecting single-quoted strings.
///
/// Handles SQL-standard escaped quotes: `''` inside a quoted string becomes `'`.
/// Example: `'O''Reilly'` → `O'Reilly`.
pub(crate) fn split_args(s: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    let mut chars = s.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\'' if !in_quote => {
                in_quote = true;
                current.push(ch);
            }
            '\'' if in_quote => {
                // Check if next char is also ' (escaped quote).
                if chars.peek() == Some(&'\'') {
                    chars.next(); // Consume the second '.
                    current.push('\''); // Keep one ' in the output.
                } else {
                    in_quote = false;
                    current.push(ch);
                }
            }
            ',' if !in_quote => {
                args.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() {
        args.push(trimmed);
    }
    args
}

/// The object name a function argument names, such as a collection or an
/// index.
///
/// A single-quoted literal names the object verbatim, as every query
/// function's literal argument does. A bare or double-quoted name follows
/// the SQL identifier rule: a bare name lowercases, a double-quoted name
/// keeps its case.
pub(crate) fn name_arg(s: &str) -> Result<String, DdlError> {
    let t = s.trim();
    if t.len() >= 2 && t.starts_with('\'') && t.ends_with('\'') {
        return Ok(t[1..t.len() - 1].to_string());
    }
    crate::control::server::shared::ddl::sql_parse::parse_ident_token(t)
}

/// Remove surrounding single quotes from a string argument.
pub(crate) fn unquote(s: &str) -> String {
    let t = s.trim();
    if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

/// Parse an i64 from a string argument.
pub(crate) fn parse_i64(s: &str, func_name: &str) -> Result<i64, DdlError> {
    s.trim().parse().map_err(|_| {
        ddl_err(
            "42601",
            format!("{func_name}: delta must be an integer, got '{}'", s.trim()),
        )
    })
}

/// Parse the optional expiry that follows the delta: `TTL => seconds`, or the
/// seconds alone. No argument means no expiry. Any other argument is refused,
/// so a misspelled option never writes a counter that does not expire.
pub(crate) fn parse_optional_ttl(args: &[String]) -> Result<u64, DdlError> {
    let text = args.join(" ");
    let text = text.trim();
    if text.is_empty() {
        return Ok(0);
    }
    let seconds = match text.get(..3) {
        Some(name) if name.eq_ignore_ascii_case("TTL") => {
            let value = text[3..].trim_start();
            value
                .strip_prefix("=>")
                .or_else(|| value.strip_prefix('='))
                .unwrap_or(value)
                .trim()
        }
        _ => text,
    };
    parse_ttl_seconds(seconds)
}

/// Parse TTL seconds → milliseconds.
fn parse_ttl_seconds(s: &str) -> Result<u64, DdlError> {
    let secs: u64 = s.parse().map_err(|_| {
        ddl_err(
            "42601",
            format!("TTL must be a positive integer (seconds), got '{s}'"),
        )
    })?;
    secs.checked_mul(1000).ok_or_else(|| {
        ddl_err(
            "22003",
            format!("TTL seconds value '{s}' overflows millisecond range"),
        )
    })
}
