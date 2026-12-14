// SPDX-License-Identifier: BUSL-1.1

//! Paren-matching helper shared by the procedure CREATE parser and the CALL
//! parser.
//!
//! Defined here so the neutral procedure family carries no pgwire dependency.

/// Find the matching closing paren for the open paren at `start`, skipping
/// quoted strings, dollar-quoted strings, quoted identifiers, and SQL comments.
///
/// Returns the index of the closing `)`, or `None` if unmatched or if an
/// enclosed literal or block comment is unterminated.
pub(super) fn find_matching_paren(s: &str, start: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.get(start) != Some(&b'(') {
        return None;
    }
    let mut depth = 0i32;
    let mut i = start;
    while i < bytes.len() {
        // A continuation byte of a multi-byte character is never structure.
        if !s.is_char_boundary(i) {
            i += 1;
            continue;
        }
        let rest = &s[i..];
        if rest.starts_with("--") {
            let offset = rest.find('\n')?;
            i += offset + 1;
            continue;
        }
        if rest.starts_with("/*") {
            i = skip_block_comment(bytes, i)?;
            continue;
        }
        if bytes[i] == b'\'' {
            let escape = i > start
                && matches!(bytes[i - 1], b'E' | b'e')
                && (i == start + 1
                    || !matches!(
                        bytes[i - 2],
                        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'$'
                    ));
            i = skip_quoted(bytes, i, b'\'', escape)?;
            continue;
        }
        if bytes[i] == b'"' {
            i = skip_quoted(bytes, i, b'"', false)?;
            continue;
        }
        if let Some(delim) = dollar_delimiter(s, i) {
            let body_start = i + delim.len();
            let rel_end = s[body_start..].find(delim)?;
            i = body_start + rel_end + delim.len();
            continue;
        }
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn skip_block_comment(bytes: &[u8], start: usize) -> Option<usize> {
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
    (depth == 0).then_some(i)
}

fn skip_quoted(bytes: &[u8], start: usize, quote: u8, escape: bool) -> Option<usize> {
    let mut i = start + 1;
    while i < bytes.len() {
        if escape && bytes[i] == b'\\' {
            i = i.checked_add(2)?;
            if i > bytes.len() {
                return None;
            }
            continue;
        }
        if bytes[i] == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            }
            return Some(i + 1);
        }
        i += 1;
    }
    None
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
mod tests {
    use super::*;

    #[test]
    fn matching_parens() {
        assert_eq!(find_matching_paren("(a, b)", 0), Some(5));
        assert_eq!(find_matching_paren("((a))", 0), Some(4));
        assert_eq!(find_matching_paren("(", 0), None);
        assert_eq!(find_matching_paren("('a ) b', 2)", 0), Some(11));
        assert_eq!(find_matching_paren("(/* ) */ 1)", 0), Some(10));
        assert_eq!(find_matching_paren("(/* /* ) */ */ 1)", 0), Some(16));
        assert_eq!(find_matching_paren("($$ ) $$, 1)", 0), Some(11));
        assert_eq!(find_matching_paren("('unterminated)", 0), None);
    }

    #[test]
    fn non_ascii_text_inside_parens_does_not_panic() {
        for s in ["(é)", "(café, 'a ) b')", "(x -- é\n)"] {
            assert_eq!(find_matching_paren(s, 0), Some(s.len() - 1), "{s}");
        }
    }
}
