// SPDX-License-Identifier: BUSL-1.1

//! Injective group-key codec for streaming materialized views.
//!
//! Each group column is serialized into a segment joined by unescaped `:`:
//! - missing field / SQL `NULL` -> `"\0"`
//! - any non-null value text -> backslash-escaped `\` (`\\`), `:` (`\:`),
//!   and `\0` (`\z`).
//!
//! Plain strings without special characters serialize verbatim (preserving
//! single-key values such as `"active"` and `"INSERT:active"`), while
//! missing/`NULL` never collide with text `"NULL"`/`"null"` and column
//! values containing `:` never collide across group boundaries.

const NULL_MARKER: &str = "\0";

/// Encode one optional JSON cell value into a collision-free group segment.
pub(crate) fn encode_json_cell(value: Option<&serde_json::Value>) -> String {
    match value {
        None | Some(serde_json::Value::Null) => NULL_MARKER.to_string(),
        Some(serde_json::Value::String(s)) => escape_str(s),
        Some(other) => escape_str(&other.to_string()),
    }
}

/// Encode a guaranteed non-null string segment (such as an event envelope field).
pub(crate) fn encode_text_cell(value: &str) -> String {
    escape_str(value)
}

/// Join already-encoded segments into a single group key string.
pub(crate) fn join_encoded_segments(parts: &[String]) -> String {
    parts.join(":")
}

/// Decode a stored group key back into `num_cols` optional column strings
/// (`None` represents SQL `NULL`).
pub(crate) fn decode_group_key(key: &str, num_cols: usize) -> Vec<Option<String>> {
    if num_cols == 0 {
        return Vec::new();
    }
    let mut cols = Vec::with_capacity(num_cols);
    let mut start = 0usize;
    let bytes = key.as_bytes();
    let mut escaped = false;
    for (idx, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            escaped = true;
        } else if b == b':' && cols.len() + 1 < num_cols {
            cols.push(decode_segment(&key[start..idx]));
            start = idx + 1;
        }
    }
    cols.push(decode_segment(&key[start..]));
    while cols.len() < num_cols {
        cols.push(None);
    }
    cols
}

fn escape_str(s: &str) -> String {
    if !s.contains(['\\', ':', '\0']) {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 4);
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            ':' => out.push_str("\\:"),
            '\0' => out.push_str("\\z"),
            other => out.push(other),
        }
    }
    out
}

fn decode_segment(raw: &str) -> Option<String> {
    if raw == NULL_MARKER {
        return None;
    }
    if !raw.contains('\\') {
        return Some(raw.to_string());
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('z') => out.push('\0'),
                Some(esc) => out.push(esc),
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_null_and_literal_strings_never_collide() {
        let k_missing = join_encoded_segments(&[encode_json_cell(None)]);
        let k_null = join_encoded_segments(&[encode_json_cell(Some(&serde_json::Value::Null))]);
        let k_upper = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("NULL")))]);
        let k_lower = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("null")))]);
        let k_nul = join_encoded_segments(&[encode_json_cell(Some(&serde_json::json!("\0")))]);

        assert_eq!(k_missing, k_null);
        assert_ne!(k_null, k_upper);
        assert_ne!(k_null, k_lower);
        assert_ne!(k_null, k_nul);
        assert_eq!(decode_group_key(&k_missing, 1), vec![None]);
        assert_eq!(decode_group_key(&k_upper, 1), vec![Some("NULL".into())]);
        assert_eq!(decode_group_key(&k_lower, 1), vec![Some("null".into())]);
        assert_eq!(decode_group_key(&k_nul, 1), vec![Some("\0".into())]);
    }

    #[test]
    fn colons_and_backslashes_preserve_column_boundaries() {
        let a = join_encoded_segments(&[
            encode_text_cell("a:b"),
            encode_json_cell(Some(&serde_json::json!("c"))),
        ]);
        let b = join_encoded_segments(&[
            encode_text_cell("a"),
            encode_json_cell(Some(&serde_json::json!("b:c"))),
        ]);
        assert_ne!(a, b);
        assert_eq!(
            decode_group_key(&a, 2),
            vec![Some("a:b".into()), Some("c".into())]
        );
        assert_eq!(
            decode_group_key(&b, 2),
            vec![Some("a".into()), Some("b:c".into())]
        );
    }
}
