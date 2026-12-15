// SPDX-License-Identifier: Apache-2.0

//! Parsing of a raw column `type_str` token — the bare type plus the inline
//! modifiers (`PRIMARY KEY`, `NOT NULL`, `DEFAULT <expr>`) the column-list
//! parser leaves attached to it.

/// Return the byte offset of the first top-level occurrence of ASCII keyword `kw`
/// in `input`, or `None` if absent.
///
/// Skips `'...'` (with `''` escapes), `"..."` (with `""` escapes), and nested
/// `(...)` expressions, matching multi-word ASCII keywords only at paren
/// depth 0 on token boundaries.
pub fn find_top_level_keyword(input: &str, kw: &str) -> Option<usize> {
    find_top_level_keyword_span(input, kw).map(|(start, _)| start)
}

/// True when `kw` appears in `input` at paren depth 0 outside quotes on token
/// boundaries.
pub fn has_top_level_keyword(input: &str, kw: &str) -> bool {
    find_top_level_keyword_span(input, kw).is_some()
}

pub(super) fn find_top_level_keyword_span(input: &str, kw: &str) -> Option<(usize, usize)> {
    if !kw.is_ascii() {
        return None;
    }
    let words: Vec<&[u8]> = kw.split_ascii_whitespace().map(str::as_bytes).collect();
    if words.is_empty() {
        return None;
    }

    let bytes = input.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && b < 0x80 => {
                if let Some(end) = match_words_at(input, bytes, i, &words) {
                    return Some((i, end));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn is_word_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

fn match_words_at(input: &str, bytes: &[u8], start: usize, words: &[&[u8]]) -> Option<usize> {
    if start > 0 && input[..start].chars().next_back().is_some_and(is_word_char) {
        return None;
    }

    let mut pos = start;
    for (idx, word) in words.iter().enumerate() {
        if idx > 0 {
            let ws_start = pos;
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            if pos == ws_start {
                return None;
            }
        }
        let end = pos + word.len();
        let slice = bytes.get(pos..end)?;
        if !slice.eq_ignore_ascii_case(word) {
            return None;
        }
        pos = end;
    }

    if pos < bytes.len() && input[pos..].chars().next().is_some_and(is_word_char) {
        return None;
    }

    Some(pos)
}

/// Parse a raw type_str token that may contain SQL modifiers and a DEFAULT clause.
///
/// Returns `(bare_type, is_primary_key, is_not_null, default_expr)`.
/// The `default_expr` is the raw expression text following the `DEFAULT` keyword,
/// trimmed of surrounding whitespace.
pub fn parse_column_type_str_full(type_str: &str) -> (String, bool, bool, Option<String>) {
    let is_pk = has_top_level_keyword(type_str, "PRIMARY KEY");
    let is_not_null = has_top_level_keyword(type_str, "NOT NULL");

    // Extract the DEFAULT clause from the type_str.
    // type_str may look like: "TEXT DEFAULT upper('x')" or "INT NOT NULL DEFAULT 1 + 2".
    let default_expr = if let Some((_, def_end)) = find_top_level_keyword_span(type_str, "DEFAULT")
    {
        let after = type_str.get(def_end..).unwrap_or("").trim();
        let expression = &after[..default_expression_end(after)];
        if expression.trim().is_empty() {
            None
        } else {
            Some(expression.trim().to_string())
        }
    } else {
        None
    };

    // Strip modifiers to get bare type token.
    let bare = type_str
        .split_whitespace()
        .next()
        .unwrap_or("")
        .trim_end_matches(',');

    (bare.to_string(), is_pk, is_not_null, default_expr)
}

/// Return the byte offset where a trailing column constraint begins. Constraint
/// keywords inside quoted strings or parenthesized expressions belong to the
/// default expression and are intentionally ignored.
fn default_expression_end(input: &str) -> usize {
    const CONSTRAINTS: &[&str] = &[
        "NOT NULL",
        "PRIMARY KEY",
        "UNIQUE",
        "CHECK",
        "REFERENCES",
        "COLLATE",
        "GENERATED",
        "CONSTRAINT",
    ];

    let bytes = input.as_bytes();
    let mut depth = 0usize;
    let mut quote = None;
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        if let Some(quoted_by) = quote {
            if byte == quoted_by {
                if index + 1 < bytes.len() && bytes[index + 1] == quoted_by {
                    index += 2;
                    continue;
                }
                quote = None;
            }
            index += 1;
            continue;
        }
        match byte {
            b'\'' | b'"' => quote = Some(byte),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && (index == 0 || bytes[index - 1].is_ascii_whitespace()) => {
                let tail = &input[index..];
                if CONSTRAINTS.iter().any(|keyword| {
                    tail.get(..keyword.len())
                        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
                        && tail
                            .as_bytes()
                            .get(keyword.len())
                            .is_none_or(|next| next.is_ascii_whitespace() || *next == b'(')
                }) {
                    return index;
                }
            }
            _ => {}
        }
        index += 1;
    }
    input.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_after_unicode_type_text_preserves_original_offsets() {
        let (bare_type, is_pk, is_not_null, default_expr) =
            parse_column_type_str_full("CUSTOMßﬀİ DEFAULT 42");
        assert_eq!(bare_type, "CUSTOMßﬀİ");
        assert!(!is_pk);
        assert!(!is_not_null);
        assert_eq!(default_expr.as_deref(), Some("42"));
    }

    #[test]
    fn default_expression_excludes_trailing_constraints() {
        let (_, _, is_not_null, default_expr) = parse_column_type_str_full(
            "TEXT DEFAULT concat('NOT NULL', upper('(CHECK)')) NOT NULL UNIQUE",
        );
        assert!(is_not_null);
        assert_eq!(
            default_expr.as_deref(),
            Some("concat('NOT NULL', upper('(CHECK)'))")
        );
    }

    #[test]
    fn quoted_default_literals_do_not_trigger_constraint_flags() {
        let (bare, is_pk, is_not_null, default_expr) =
            parse_column_type_str_full("TEXT DEFAULT 'not null'");
        assert_eq!(bare, "TEXT");
        assert!(!is_pk);
        assert!(!is_not_null);
        assert_eq!(default_expr.as_deref(), Some("'not null'"));

        let (_, is_pk, is_not_null, default_expr) =
            parse_column_type_str_full("TEXT DEFAULT 'primary key'");
        assert!(!is_pk);
        assert!(!is_not_null);
        assert_eq!(default_expr.as_deref(), Some("'primary key'"));

        let (_, is_pk, is_not_null, default_expr) =
            parse_column_type_str_full("TEXT DEFAULT 'it''s not null'");
        assert!(!is_pk);
        assert!(!is_not_null);
        assert_eq!(default_expr.as_deref(), Some("'it''s not null'"));
    }

    #[test]
    fn nested_paren_and_double_quoted_keywords_are_ignored_at_top_level() {
        let (_, is_pk, is_not_null, default_expr) = parse_column_type_str_full(
            "INT GENERATED ALWAYS AS (CASE WHEN x IS NOT NULL THEN 1 ELSE 0 END) STORED",
        );
        assert!(!is_pk);
        assert!(!is_not_null);
        assert_eq!(default_expr, None);

        assert!(!has_top_level_keyword(
            r#"TEXT DEFAULT "not null" CHECK ("primary"" key" <> 'default')"#,
            "NOT NULL"
        ));
        assert!(!has_top_level_keyword(
            r#"TEXT DEFAULT "not null" CHECK ("primary"" key" <> 'default')"#,
            "PRIMARY KEY"
        ));
        assert_eq!(
            find_top_level_keyword("INT   PRIMARY   KEY", "PRIMARY KEY"),
            Some(6)
        );
        assert!(!has_top_level_keyword("TEXT DEFAULT_VAL", "DEFAULT"));
    }
}
