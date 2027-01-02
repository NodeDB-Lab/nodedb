// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 16 lexical literal normalization before `sqlparser-rs`:
//!
//! - Non-decimal integer literals (`0x1F`, `0b101`, `0o77`, with optional `_`
//!   separators including `0x_1F`).
//! - Underscore digit separators in decimal/float numeric literals
//!   (`1_000`, `1_000.5_0`, `1_0e1_0`).
//! - SQL-standard multiline string literal continuation (`'a'\n'b'`,
//!   `E'a\n'\n'b'`, with comments/whitespace containing at least one newline
//!   between chunks).
//!
//! Comments, double-quoted identifiers, dollar-quoted strings, and interior
//! bytes of string literals are passed through untouched.

use std::borrow::Cow;

use crate::error::{Result, SqlError};

/// Rewrite PostgreSQL 16 literals and decode valid `E'...'` escape string
/// constants (including UTF-16 surrogate pairs) before passing SQL to
/// `sqlparser-rs`.
pub(crate) fn normalize_sql_for_parser(sql: &str) -> Result<Cow<'_, str>> {
    let normalized = normalize_pg16_literals(sql)?;
    match nodedb_types::escape_string::plain_escape_strings(&normalized) {
        Cow::Borrowed(_) => Ok(normalized),
        Cow::Owned(plain) => Ok(Cow::Owned(plain)),
    }
}

/// Rewrite PostgreSQL 16 radix integers, numeric underscores, and multiline
/// string continuations into standard SQL tokens that `sqlparser-rs` parses.
pub fn normalize_pg16_literals(sql: &str) -> Result<Cow<'_, str>> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut out = String::new();
    let mut copied = 0usize;
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];

        // Line comment `-- ...`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i = skip_line_comment(bytes, i);
            continue;
        }
        // Nestable block comment `/* ... */`
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = skip_block_comment(bytes, i);
            continue;
        }
        // Double-quoted identifier `"..."`
        if b == b'"' {
            i = skip_double_quoted(bytes, i);
            continue;
        }
        // Dollar-quoted string `$$...$$` / `$tag$...$tag$`
        if b == b'$'
            && let Some(end) = try_skip_dollar_quote(sql, i)
        {
            i = end;
            continue;
        }

        // Escape string `E'...'` / `e'...'` or plain `'...'` (with optional multiline continuation).
        let word_start = i == 0 || !is_word_byte(bytes[i - 1]);
        let is_escape = word_start && matches!(b, b'E' | b'e') && bytes.get(i + 1) == Some(&b'\'');
        if is_escape || b == b'\'' {
            let can_continue = is_escape || word_start;
            let quote_pos = if is_escape { i + 1 } else { i };
            let Some(first_end) = scan_single_quoted(bytes, quote_pos, is_escape) else {
                // Unterminated literal: leave verbatim for sqlparser error.
                break;
            };
            if can_continue
                && let Some((merged, final_end)) =
                    try_merge_multiline_strings(sql, i, first_end, is_escape)
            {
                out.push_str(&sql[copied..i]);
                out.push_str(&merged);
                copied = final_end;
                i = final_end;
                continue;
            }
            i = first_end;
            continue;
        }

        // Radix integer literals: `0x...`, `0b...`, `0o...`
        let after_range_dots = i >= 2 && bytes[i - 1] == b'.' && bytes[i - 2] == b'.';
        let num_start =
            i == 0 || (!is_word_byte(bytes[i - 1]) && (bytes[i - 1] != b'.' || after_range_dots));
        if num_start
            && b == b'0'
            && let Some(radix) = bytes.get(i + 1).and_then(|&c| radix_for_prefix(c))
        {
            let (replacement, end) = parse_radix_integer(sql, i, radix)?;
            out.push_str(&sql[copied..i]);
            out.push_str(&replacement);
            copied = end;
            i = end;
            continue;
        }

        // Decimal/float literal with optional `_` separators (`1_000`, `1_000.5_0`, `.5_0`).
        let starts_decimal = num_start
            && (b.is_ascii_digit()
                || (b == b'.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)));
        if starts_decimal {
            if let Some((replacement, end)) = scan_decimal_with_underscores(sql, i)? {
                out.push_str(&sql[copied..i]);
                out.push_str(&replacement);
                copied = end;
                i = end;
            } else {
                i = advance_plain_number(bytes, i);
            }
            continue;
        }

        i += 1;
    }

    if copied == 0 {
        return Ok(Cow::Borrowed(sql));
    }
    out.push_str(&sql[copied..]);
    Ok(Cow::Owned(out))
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn radix_for_prefix(b: u8) -> Option<u32> {
    match b {
        b'x' | b'X' => Some(16),
        b'b' | b'B' => Some(2),
        b'o' | b'O' => Some(8),
        _ => None,
    }
}

fn skip_line_comment(bytes: &[u8], start: usize) -> usize {
    let mut i = start + 2;
    while i < bytes.len() && bytes[i] != b'\n' {
        i += 1;
    }
    if i < bytes.len() { i + 1 } else { i }
}

fn skip_block_comment(bytes: &[u8], start: usize) -> usize {
    let mut i = start + 2;
    let mut depth = 1usize;
    while i < bytes.len() && depth > 0 {
        if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
        } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
        } else {
            i += 1;
        }
    }
    i
}

fn skip_double_quoted(bytes: &[u8], start: usize) -> usize {
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == b'"' {
            i += 1;
            if bytes.get(i) == Some(&b'"') {
                i += 1;
            } else {
                break;
            }
        } else {
            i += 1;
        }
    }
    i
}

/// The end of the dollar-quoted string that opens at `open`, or the end of
/// `sql` when it does not close. `None` when no such string opens there.
pub(crate) fn try_skip_dollar_quote(sql: &str, open: usize) -> Option<usize> {
    let rest = &sql[open + 1..];
    let tag_len = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|&at| {
            rest[at..].starts_with('$')
                && (at == 0 || !rest.starts_with(|c: char| c.is_ascii_digit()))
        })?;
    let body = open + tag_len + 2;
    let delimiter = &sql[open..body];
    Some(
        sql[body..]
            .find(delimiter)
            .map_or(sql.len(), |at| body + at + delimiter.len()),
    )
}

/// Scan a single-quoted literal starting at its opening `'`. Returns `Some(end)`
/// (one past the closing `'`), or `None` if unterminated.
fn scan_single_quoted(bytes: &[u8], open: usize, escapes: bool) -> Option<usize> {
    let mut i = open + 1;
    while i < bytes.len() {
        if escapes && bytes[i] == b'\\' {
            i += 2;
        } else if bytes[i] == b'\'' {
            i += 1;
            if bytes.get(i) == Some(&b'\'') {
                i += 1;
            } else {
                return Some(i);
            }
        } else {
            i += 1;
        }
    }
    None
}

/// Merge adjacent single-quoted string literals separated by whitespace/comments
/// containing at least one newline (`\n` or `\r`). Returns `None` if no
/// continuation chunk follows.
fn try_merge_multiline_strings(
    sql: &str,
    first_start: usize,
    first_end: usize,
    escapes: bool,
) -> Option<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut cursor = first_end;
    let mut merged: Option<String> = None;

    loop {
        let mut scan = cursor;
        let mut saw_newline = false;
        while scan < bytes.len() {
            match bytes[scan] {
                b'\n' | b'\r' => {
                    saw_newline = true;
                    scan += 1;
                }
                b' ' | b'\t' | 0x0C => scan += 1,
                b'-' if bytes.get(scan + 1) == Some(&b'-') => {
                    let next = skip_line_comment(bytes, scan);
                    if bytes[scan..next].iter().any(|&c| c == b'\n' || c == b'\r') {
                        saw_newline = true;
                    }
                    scan = next;
                }
                b'/' if bytes.get(scan + 1) == Some(&b'*') => {
                    let next = skip_block_comment(bytes, scan);
                    if bytes[scan..next].iter().any(|&c| c == b'\n' || c == b'\r') {
                        saw_newline = true;
                    }
                    scan = next;
                }
                _ => break,
            }
        }
        if !saw_newline || bytes.get(scan) != Some(&b'\'') {
            break;
        }
        let next_end = scan_single_quoted(bytes, scan, escapes)?;
        let buf = merged.get_or_insert_with(|| sql[first_start..first_end - 1].to_string());
        buf.push_str(&sql[scan + 1..next_end - 1]);
        cursor = next_end;
    }

    let mut buf = merged?;
    buf.push('\'');
    Some((buf, cursor))
}

/// Parse a PostgreSQL 16 `0x`/`0b`/`0o` integer literal at `start` into its
/// exact decimal digit spelling.
fn parse_radix_integer(sql: &str, start: usize, radix: u32) -> Result<(String, usize)> {
    let bytes = sql.as_bytes();
    let mut end = start + 2;
    while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
        end += 1;
    }
    let raw = &sql[start..end];
    let body = &sql[start + 2..end];
    if body.is_empty()
        || body.ends_with('_')
        || body.contains("__")
        || bytes.get(end) == Some(&b'.')
    {
        return Err(SqlError::Parse {
            detail: format!("invalid integer literal: \"{raw}\""),
        });
    }
    let mut digits = String::with_capacity(body.len());
    for ch in body.chars() {
        if ch == '_' {
            continue;
        }
        if ch.to_digit(radix).is_none() {
            return Err(SqlError::Parse {
                detail: format!("invalid integer literal: \"{raw}\""),
            });
        }
        digits.push(ch);
    }
    if digits.is_empty() {
        return Err(SqlError::Parse {
            detail: format!("invalid integer literal: \"{raw}\""),
        });
    }
    let value =
        u128::from_str_radix(&digits, radix).map_err(|_| SqlError::NumericLiteralOutOfRange {
            literal: raw.to_string(),
        })?;
    Ok((value.to_string(), end))
}

/// Scan a decimal/float numeric literal starting at `start`. Returns `Ok(None)`
/// when the literal contains no `_` separator (so it passes through unchanged),
/// `Ok(Some((cleaned, end)))` when valid `_` separators are stripped, or
/// `Err(SqlError::Parse)` on malformed underscore placement (e.g. `1__0`,
/// `1_`, `1_.5`, `1._5`, `1_e2`, `1e_2`, `1_foo`).
fn scan_decimal_with_underscores(sql: &str, start: usize) -> Result<Option<(String, usize)>> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = start;
    let mut has_underscore = false;

    // Integer part.
    let int_start = i;
    while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'_') {
        if bytes[i] == b'_' {
            has_underscore = true;
        }
        i += 1;
    }
    let int_part = &sql[int_start..i];

    // Optional fractional part (guard against `..` range operator).
    let mut frac_part: Option<&str> = None;
    if i < len && bytes[i] == b'.' && bytes.get(i + 1) != Some(&b'.') {
        let dot_pos = i;
        let next = bytes.get(i + 1).copied();
        if next.is_some_and(|c| c.is_ascii_digit() || c == b'_') || !int_part.is_empty() {
            i += 1;
            let frac_start = i;
            while i < len && (bytes[i].is_ascii_digit() || bytes[i] == b'_') {
                if bytes[i] == b'_' {
                    has_underscore = true;
                }
                i += 1;
            }
            frac_part = Some(&sql[frac_start..i]);
            let _ = dot_pos;
        }
    }

    // Optional exponent part (`e` / `E` followed by optional sign and digit/`_`).
    let mut exp_part: Option<(bool, Option<u8>, &str)> = None;
    if i < len && matches!(bytes[i], b'e' | b'E') {
        let mut scan = i + 1;
        let sign = if scan < len && matches!(bytes[scan], b'+' | b'-') {
            let s = bytes[scan];
            scan += 1;
            Some(s)
        } else {
            None
        };
        if scan < len && (bytes[scan].is_ascii_digit() || bytes[scan] == b'_') {
            let exp_start = scan;
            while scan < len && (bytes[scan].is_ascii_digit() || bytes[scan] == b'_') {
                if bytes[scan] == b'_' {
                    has_underscore = true;
                }
                scan += 1;
            }
            exp_part = Some((true, sign, &sql[exp_start..scan]));
            i = scan;
        }
    }

    if !has_underscore {
        return Ok(None);
    }

    // Trailing word characters after an underscored numeric literal (`1_foo`, `1_000e`)
    // are a PostgreSQL 16 syntax error.
    let trailing_junk = i < len && is_word_byte(bytes[i]);
    let raw = &sql[start..i];

    let valid_part = |part: &str, allow_empty: bool| -> bool {
        if part.is_empty() {
            return allow_empty;
        }
        !part.starts_with('_') && !part.ends_with('_') && !part.contains("__")
    };

    let int_ok = valid_part(int_part, frac_part.is_some());
    let frac_ok = frac_part.is_none_or(|f| valid_part(f, !int_part.is_empty()));
    let exp_ok = exp_part.is_none_or(|(_, _, e)| valid_part(e, false));

    if trailing_junk || !int_ok || !frac_ok || !exp_ok {
        return Err(SqlError::Parse {
            detail: format!("invalid numeric literal: \"{raw}\""),
        });
    }

    let mut cleaned = String::with_capacity(i - start);
    for ch in int_part.chars() {
        if ch != '_' {
            cleaned.push(ch);
        }
    }
    if let Some(frac) = frac_part {
        cleaned.push('.');
        for ch in frac.chars() {
            if ch != '_' {
                cleaned.push(ch);
            }
        }
    }
    if let Some((_, sign, exp)) = exp_part {
        cleaned.push('e');
        if let Some(s) = sign {
            cleaned.push(s as char);
        }
        for ch in exp.chars() {
            if ch != '_' {
                cleaned.push(ch);
            }
        }
    }
    Ok(Some((cleaned, i)))
}

/// Advance past a plain numeric token (containing no `_`) so inner digits do
/// not re-trigger scanning.
fn advance_plain_number(bytes: &[u8], start: usize) -> usize {
    let mut i = start;
    if bytes[i] == b'.' {
        i += 1;
    }
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' && bytes.get(i + 1) != Some(&b'.') {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        let mut scan = i + 1;
        if scan < bytes.len() && matches!(bytes[scan], b'+' | b'-') {
            scan += 1;
        }
        if scan < bytes.len() && bytes[scan].is_ascii_digit() {
            i = scan;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
    }
    i
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_pg16_radix_integers() {
        assert_eq!(
            normalize_pg16_literals("SELECT 0x1F, 0b101, 0o77, 0X_1_0, -0x10").unwrap(),
            "SELECT 31, 5, 63, 16, -16"
        );
    }

    #[test]
    fn refuses_malformed_radix_integers() {
        for bad in [
            "SELECT 0x",
            "SELECT 0x_",
            "SELECT 0x1F_",
            "SELECT 0x1__F",
            "SELECT 0x1G",
            "SELECT 0b102",
            "SELECT 0o78",
            "SELECT 0x1F.5",
        ] {
            assert!(
                matches!(normalize_pg16_literals(bad), Err(SqlError::Parse { .. })),
                "{bad} must fail with SqlError::Parse"
            );
        }
    }

    #[test]
    fn normalizes_numeric_underscore_separators() {
        assert_eq!(
            normalize_pg16_literals("SELECT 1_000, 1_000.5_0, 1_0e1_0, .5_0, 1_000 e").unwrap(),
            "SELECT 1000, 1000.50, 10e10, .50, 1000 e"
        );
        // Range operator `..` is preserved.
        assert_eq!(
            normalize_pg16_literals("SELECT 1_000..2_000").unwrap(),
            "SELECT 1000..2000"
        );
    }

    #[test]
    fn refuses_malformed_numeric_underscores() {
        for bad in [
            "SELECT 1__000",
            "SELECT 1_000_",
            "SELECT 1_.5",
            "SELECT 1._5",
            "SELECT 1_e5",
            "SELECT 1e_5",
            "SELECT 1e+_5",
            "SELECT 1e5_",
            "SELECT 1_foo",
        ] {
            assert!(
                matches!(normalize_pg16_literals(bad), Err(SqlError::Parse { .. })),
                "{bad} must fail with SqlError::Parse"
            );
        }
    }

    #[test]
    fn merges_multiline_string_continuations_only_across_newline() {
        assert_eq!(
            normalize_pg16_literals("SELECT 'a'\n'b'").unwrap(),
            "SELECT 'ab'"
        );
        assert_eq!(
            normalize_pg16_literals("SELECT 'a' -- comment\n  'b'\r\n'c'").unwrap(),
            "SELECT 'abc'"
        );
        assert_eq!(
            normalize_pg16_literals("SELECT E'a\\n'\n'b'").unwrap(),
            r"SELECT E'a\nb'"
        );
        // Same-line adjacent strings do not merge.
        assert_eq!(
            normalize_pg16_literals("SELECT 'a' 'b'").unwrap(),
            "SELECT 'a' 'b'"
        );
    }

    #[test]
    fn leaves_strings_comments_and_identifiers_untouched() {
        let sql = r#"SELECT '0x1F 1_000', "0x1F", col_1, $$0b101 'a'
'b'$$ -- 0o77
FROM t"#;
        assert!(matches!(
            normalize_pg16_literals(sql).unwrap(),
            Cow::Borrowed(s) if s == sql
        ));
    }
}
