// SPDX-License-Identifier: BUSL-1.1

//! Closed statement allowlist for server-run procedural bodies (triggers,
//! scheduled jobs, alerts, and cross-shard trigger apply).
//!
//! Only DML, query, graph, procedure-call, and publish statements are allowed
//! inside server-run bodies. Administrative DDL and DCL statements are refused
//! with SQLSTATE `42501` (`RejectedAuthz`).

use crate::types::TenantId;

const ALLOWED_LEADING_KEYWORDS: &[&str] = &[
    "CALL", "DELETE", "GRAPH", "INSERT", "MATCH", "MERGE", "SELECT", "TRUNCATE", "UPDATE",
    "UPSERT", "WITH",
];

/// Refuse statements outside the server-run body closed allowlist with `42501`.
///
/// Splits top-level `;`-separated statements outside quotes, dollar-quotes,
/// and comments, and requires every statement to lead with one of the allowed
/// keywords (`CALL`, `DELETE`, `GRAPH`, `INSERT`, `MATCH`, `MERGE`, `SELECT`,
/// `TRUNCATE`, `UPDATE`, `UPSERT`, `WITH`, or `PUBLISH TO`).
pub(super) fn require_body_statement(sql: &str, tenant_id: TenantId) -> crate::Result<()> {
    let pieces = split_top_level_statements(sql);
    let mut checked_any = false;
    for stmt in pieces {
        if has_only_whitespace_or_comments(stmt) {
            continue;
        }
        checked_any = true;
        check_single_statement(stmt, tenant_id)?;
    }
    if !checked_any {
        return Err(rejected(tenant_id, "<empty>"));
    }
    Ok(())
}

fn rejected(tenant_id: TenantId, keyword: &str) -> crate::Error {
    crate::Error::RejectedAuthz {
        tenant_id,
        resource: format!(
            "statement '{keyword}' is not permitted inside a server-run procedural body"
        ),
    }
}

fn check_single_statement(stmt: &str, tenant_id: TenantId) -> crate::Result<()> {
    let after_leading = skip_ws_and_comments(stmt);
    let Some((first, rest)) = read_leading_word(after_leading) else {
        let preview: String = after_leading.chars().take(16).collect();
        return Err(rejected(tenant_id, &preview));
    };

    if ALLOWED_LEADING_KEYWORDS
        .iter()
        .any(|allowed| first.eq_ignore_ascii_case(allowed))
    {
        return Ok(());
    }

    if first.eq_ignore_ascii_case("PUBLISH") {
        let after_publish = skip_ws_and_comments(rest);
        if let Some((second, after_to)) = read_leading_word(after_publish)
            && second.eq_ignore_ascii_case("TO")
        {
            let tail = skip_ws_and_comments(after_to);
            if tail.is_empty() || tail.len() < after_to.len() {
                return Ok(());
            }
        }
    }

    Err(rejected(tenant_id, &first.to_ascii_uppercase()))
}

fn has_only_whitespace_or_comments(s: &str) -> bool {
    skip_ws_and_comments(s).is_empty()
}

fn skip_ws_and_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(after) = s.strip_prefix("--") {
            match after.find('\n') {
                Some(nl) => s = &after[nl + 1..],
                None => return "",
            }
            continue;
        }
        if s.starts_with("/*") {
            let bytes = s.as_bytes();
            let mut i = 2usize;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth != 0 {
                // Keep unterminated block comments visible so callers refuse them
                // cleanly instead of treating them as empty trailing whitespace.
                return s;
            }
            s = &s[i..];
            continue;
        }
        return s;
    }
}

fn read_leading_word(s: &str) -> Option<(&str, &str)> {
    let first = s.chars().next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    let end = s
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(s.len());
    Some((&s[..end], &s[end..]))
}

fn split_top_level_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let rest = &sql[i..];
        if rest.starts_with("--") {
            i = rest.find('\n').map_or(bytes.len(), |nl| i + nl + 1);
            continue;
        }
        if rest.starts_with("/*") {
            i = skip_block_comment_end(bytes, i);
            continue;
        }
        let is_escape_quote = (bytes[i] == b'E' || bytes[i] == b'e')
            && bytes.get(i + 1) == Some(&b'\'')
            && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'));
        if bytes[i] == b'\'' || is_escape_quote {
            let quote_pos = if is_escape_quote { i + 1 } else { i };
            i = skip_quoted_end(bytes, quote_pos, b'\'', is_escape_quote);
            continue;
        }
        if bytes[i] == b'"' {
            i = skip_quoted_end(bytes, i, b'"', false);
            continue;
        }
        if let Some(delim) = dollar_delimiter(sql, i) {
            let body = i + delim.len();
            i = sql[body..]
                .find(delim)
                .map_or(bytes.len(), |rel| body + rel + delim.len());
            continue;
        }
        if bytes[i] == b';' {
            out.push(&sql[start..i]);
            start = i + 1;
        }
        i += 1;
    }
    if start < sql.len() {
        out.push(&sql[start..]);
    }
    out
}

fn skip_block_comment_end(bytes: &[u8], start: usize) -> usize {
    let mut i = start + 2;
    let mut depth = 1usize;
    while i < bytes.len() && depth > 0 {
        if bytes[i..].starts_with(b"/*") {
            depth += 1;
            i += 2;
        } else if bytes[i..].starts_with(b"*/") {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn skip_quoted_end(bytes: &[u8], start: usize, quote: u8, escape: bool) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if escape && bytes[i] == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if bytes[i] == quote {
            i += 1;
            if i < bytes.len() && bytes[i] == quote {
                i += 1;
                continue;
            }
            return i;
        }
        i += 1;
    }
    bytes.len()
}

fn dollar_delimiter(s: &str, start: usize) -> Option<&str> {
    let bytes = s.as_bytes();
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let mut i = start + 1;
    while bytes
        .get(i)
        .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        i += 1;
    }
    (bytes.get(i) == Some(&b'$')).then(|| &s[start..=i])
}

#[cfg(test)]
#[path = "body_statements_tests.rs"]
mod tests;
