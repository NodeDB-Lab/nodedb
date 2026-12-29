// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL escape string constants (`E'a\nb'`) as plain ones (`'a<LF>b'`).
//!
//! A procedural body and a stored predicate keep their SQL as text, and each
//! has readers that know a plain constant only. The text takes its plain
//! spelling once, where it enters.

use std::borrow::Cow;

/// `sql` with each `E'...'` constant written as a plain `'...'` constant of
/// the same text.
///
/// Comments, plain constants, quoted identifiers and dollar-quoted text pass
/// through unchanged. So does an escape constant that names no text: an
/// unterminated one, or one with a bad code point or a zero byte.
pub fn plain_escape_strings(sql: &str) -> Cow<'_, str> {
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        let word_start = i == 0 || !is_word_byte(bytes[i - 1]);
        if matches!(bytes[i], b'E' | b'e') && word_start && bytes.get(i + 1) == Some(&b'\'') {
            let end = quoted_end(bytes, i + 1, b'\'', true);
            if let Some(text) = escaped_text(&sql[i + 1..end]) {
                out.push_str(&sql[copied..i]);
                out.push('\'');
                out.push_str(&text.replace('\'', "''"));
                out.push('\'');
                copied = end;
            }
            i = end;
            continue;
        }
        i = match bytes[i] {
            quote @ (b'\'' | b'"') => quoted_end(bytes, i, quote, false),
            b'-' if bytes[i..].starts_with(b"--") => {
                sql[i..].find('\n').map_or(bytes.len(), |at| i + at)
            }
            b'/' if bytes[i..].starts_with(b"/*") => comment_end(bytes, i),
            b'$' if word_start => dollar_end(sql, i),
            _ => i + 1,
        };
    }
    if copied == 0 {
        return Cow::Borrowed(sql);
    }
    out.push_str(&sql[copied..]);
    Cow::Owned(out)
}

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$' || byte >= 0x80
}

/// The position after the text quoted by `quote` that opens at `open`. A
/// doubled quote stands for itself, and with `escapes` a backslash keeps the
/// next byte in the text.
fn quoted_end(bytes: &[u8], open: usize, quote: u8, escapes: bool) -> usize {
    let mut i = open + 1;
    while i < bytes.len() {
        if escapes && bytes[i] == b'\\' {
            i += 2;
        } else if bytes[i] != quote {
            i += 1;
        } else if bytes.get(i + 1) == Some(&quote) {
            i += 2;
        } else {
            return i + 1;
        }
    }
    bytes.len()
}

fn comment_end(bytes: &[u8], open: usize) -> usize {
    let mut depth = 1;
    let mut i = open + 2;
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
    i.min(bytes.len())
}

/// The position after the dollar-quoted text that opens at `open`, or after
/// the `$` when none does. A body in dollar quotes keeps its own constants.
fn dollar_end(sql: &str, open: usize) -> usize {
    let rest = &sql[open + 1..];
    let tag = rest
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|&at| {
            rest[at..].starts_with('$') && !rest.starts_with(|c: char| c.is_ascii_digit())
        });
    let Some(tag) = tag else {
        return open + 1;
    };
    let body = open + tag + 2;
    let delimiter = &sql[open..body];
    sql[body..]
        .find(delimiter)
        .map_or(sql.len(), |at| body + at + delimiter.len())
}

/// The text of `constant`, the quoted part of an escape constant with both
/// its quotes. `None` when it names no text.
fn escaped_text(constant: &str) -> Option<String> {
    let inner = constant.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut text = Vec::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\'' {
            // The scan ends at a lone quote, so this one is doubled.
            chars.next().filter(|next| *next == '\'')?;
            text.push(b'\'');
            continue;
        }
        if c != '\\' {
            push_char(&mut text, c);
            continue;
        }
        let digits = |chars: &mut std::iter::Peekable<std::str::Chars<'_>>, radix, most| {
            let mut value = 0;
            let mut read = 0;
            while read < most
                && let Some(digit) = chars.peek().and_then(|c| c.to_digit(radix))
            {
                value = value * radix + digit;
                read += 1;
                chars.next();
            }
            (value, read)
        };
        match chars.next()? {
            'b' => text.push(8),
            'f' => text.push(12),
            'n' => text.push(b'\n'),
            'r' => text.push(b'\r'),
            't' => text.push(b'\t'),
            'x' => match digits(&mut chars, 16, 2) {
                (_, 0) => text.push(b'x'),
                (byte, _) => text.push(byte as u8),
            },
            first @ '0'..='7' => {
                let (rest, read) = digits(&mut chars, 8, 2);
                text.push((first.to_digit(8)? * 8u32.pow(read) + rest) as u8);
            }
            form @ ('u' | 'U') => {
                let wanted = if form == 'u' { 4 } else { 8 };
                let (code, read) = digits(&mut chars, 16, wanted);
                if read != wanted {
                    return None;
                }
                if (0xD800..=0xDBFF).contains(&code) {
                    if chars.next() != Some('\\') {
                        return None;
                    }
                    let low_form = chars.next()?;
                    let low_wanted = match low_form {
                        'u' => 4,
                        'U' => 8,
                        _ => return None,
                    };
                    let (low, low_read) = digits(&mut chars, 16, low_wanted);
                    if low_read != low_wanted || !(0xDC00..=0xDFFF).contains(&low) {
                        return None;
                    }
                    let combined = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                    push_char(&mut text, char::from_u32(combined)?);
                } else {
                    push_char(&mut text, char::from_u32(code)?);
                }
            }
            other => push_char(&mut text, other),
        }
    }
    String::from_utf8(text)
        .ok()
        .filter(|text| !text.contains('\0'))
}

fn push_char(text: &mut Vec<u8>, c: char) {
    text.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_escape_names_its_text() {
        for (sql, plain) in [
            (r"E'a\\\'b'", r"'a\''b'"),
            (r"e'a\nb\tc'", "'a\nb\tc'"),
            (r"E'\x41\101\u00e9\U0001F600'", "'AAé😀'"),
            (r"E'it''s'", "'it''s'"),
            (r"E'\q'", "'q'"),
            (r"x = E'\'' || E'b'", "x = '''' || 'b'"),
            (r"E'\xc3\xa9'", "'é'"),
            (r"E'\ud83d\ude00'", "'😀'"),
            (r"E'hi \uD83D\uDE00!'", "'hi 😀!'"),
            (r"E'\U0000D83D\U0000DE00'", "'😀'"),
        ] {
            assert_eq!(plain_escape_strings(sql), plain, "{sql}");
        }
    }

    #[test]
    fn other_text_passes_unchanged() {
        for sql in [
            r"'E\' || 'x'",
            r"name'E'",
            r#""E'a\'""#,
            "-- E'a\\n'\n1",
            "/* E'a\\n' /* */ E'b\\n' */",
            r"$$ E'a\n' $$",
            r"$body$ E'a\n' $body$",
            r"E'open",
            r"E'\ud800'",
            r"E'\ude00'",
            r"E'\ud83d\u0041'",
            r"E'\ud83dx'",
            r"E'\0'",
            "$1 + 2",
        ] {
            assert!(
                matches!(plain_escape_strings(sql), Cow::Borrowed(same) if same == sql),
                "{sql}"
            );
        }
    }
}
