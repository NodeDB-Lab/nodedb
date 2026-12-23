// SPDX-License-Identifier: BUSL-1.1

//! The leading words of a SQL statement, read past whitespace and comments.

/// Strip leading comments/whitespace and a `PUBLISH <ws/comment> TO` prefix.
/// Returns the remainder after `TO` when a word boundary follows `TO`.
pub(crate) fn strip_publish_to_prefix(sql: &str) -> Option<&str> {
    let after_leading = skip_ws_and_comments(sql.trim_end().trim_end_matches(';'));
    let (first, rest) = read_leading_word(after_leading)?;
    if !first.eq_ignore_ascii_case("PUBLISH") {
        return None;
    }
    let after_publish = skip_ws_and_comments(rest);
    if after_publish.len() == rest.len() {
        return None;
    }
    let (second, after_to) = read_leading_word(after_publish)?;
    if !second.eq_ignore_ascii_case("TO") {
        return None;
    }
    let tail = skip_ws_and_comments(after_to);
    if !tail.is_empty() && tail.len() == after_to.len() {
        return None;
    }
    Some(tail)
}

/// `s` after its leading whitespace, `--` comments and nested `/* */`
/// comments. An unterminated block comment stays in place, so a caller
/// refuses it and never reads it as an empty statement.
pub(crate) fn skip_ws_and_comments(mut s: &str) -> &str {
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
                return s;
            }
            s = &s[i..];
            continue;
        }
        return s;
    }
}

/// The ASCII word `s` starts with, and the text after it. `None` when `s`
/// starts with anything else.
pub(crate) fn read_leading_word(s: &str) -> Option<(&str, &str)> {
    let first = s.chars().next()?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        return None;
    }
    let end = s
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(s.len());
    Some((&s[..end], &s[end..]))
}
