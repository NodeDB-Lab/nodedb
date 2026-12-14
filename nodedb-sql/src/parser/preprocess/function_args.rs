// SPDX-License-Identifier: Apache-2.0

//! Rewrite `{ key: val }` object literals appearing inside function-call
//! argument positions to JSON string literals: `'{"key": val}'`.

use super::lex::{SqlSegment, segments};
use crate::parser::object_literal::{object_literal_end, parse_object_literal};

/// Detect patterns like `func(arg1, arg2, { key: val })` and rewrite the
/// `{ }` to a single-quoted JSON string. Only rewrites `{ }` that appear
/// inside parentheses (function calls), not at statement level (INSERT).
pub(super) fn rewrite_object_literal_args(sql: &str) -> Option<String> {
    let mut result = String::with_capacity(sql.len());
    let mut found = false;
    let mut paren_depth: i32 = 0;

    // A rewritten literal spans quoted segments too. Bytes before `skip_until`
    // are already written.
    let mut skip_until = 0;

    for seg in segments(sql) {
        match seg {
            // Non-text segments (string literals, quoted idents, comments) are
            // passed through opaquely — never scanned for `{`.
            SqlSegment::SingleQuotedString(s)
            | SqlSegment::QuotedIdent(s)
            | SqlSegment::LineComment(s)
            | SqlSegment::BlockComment(s) => {
                let base = s.as_ptr() as usize - sql.as_ptr() as usize;
                if base >= skip_until {
                    result.push_str(s);
                } else if let Some(rest) = s.get(skip_until - base..) {
                    result.push_str(rest);
                }
            }
            SqlSegment::Text(t) => {
                let base = t.as_ptr() as usize - sql.as_ptr() as usize;
                for (offset, c) in t.char_indices() {
                    let at = base + offset;
                    if at < skip_until {
                        continue;
                    }
                    match c {
                        '(' => paren_depth += 1,
                        ')' => paren_depth = paren_depth.saturating_sub(1),
                        '{' if paren_depth > 0 => {
                            // The literal can hold quoted keys and values, so
                            // it is read from the whole statement.
                            let rest = &sql[at..];
                            if let Some(end) = object_literal_end(rest)
                                && let Some(Ok(fields)) = parse_object_literal(&rest[..end])
                            {
                                let json = value_map_to_json(&fields);
                                result.push_str(&nodedb_types::sql_quote::quote_literal(&json));
                                skip_until = at + end;
                                found = true;
                                continue;
                            }
                        }
                        _ => {}
                    }
                    result.push(c);
                }
            }
        }
    }

    if found { Some(result) } else { None }
}

/// Convert a parsed field map to a JSON string without external serializer.
pub(super) fn value_map_to_json(
    fields: &std::collections::HashMap<String, nodedb_types::Value>,
) -> String {
    let mut parts = Vec::with_capacity(fields.len());
    let mut entries: Vec<_> = fields.iter().collect();
    entries.sort_by_key(|(k, _)| k.as_str());
    for (key, val) in entries {
        parts.push(format!("{}:{}", json_string(key), value_to_json(val)));
    }
    format!("{{{}}}", parts.join(","))
}

/// Convert a single `Value` to JSON text.
fn value_to_json(value: &nodedb_types::Value) -> String {
    match value {
        nodedb_types::Value::String(s) => json_string(s),
        nodedb_types::Value::Integer(n) => n.to_string(),
        nodedb_types::Value::Float(f) => {
            if f.is_finite() {
                format!("{f}")
            } else {
                // JSON has no representation for NaN / ±inf; serialize as
                // `null` to keep the output parseable.
                "null".to_string()
            }
        }
        nodedb_types::Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        nodedb_types::Value::Null => "null".to_string(),
        nodedb_types::Value::Array(items) => {
            let inner: Vec<String> = items.iter().map(value_to_json).collect();
            format!("[{}]", inner.join(","))
        }
        nodedb_types::Value::Object(map) => value_map_to_json(map),
        // A typed scalar is its canonical text, a decimal its exact digits.
        nodedb_types::Value::Uuid(u) | nodedb_types::Value::Ulid(u) => json_string(u),
        nodedb_types::Value::Decimal(d) => json_string(&d.to_string()),
        nodedb_types::Value::DateTime(at) | nodedb_types::Value::NaiveDateTime(at) => {
            json_string(&at.to_iso8601())
        }
        nodedb_types::Value::Bytes(b) => {
            json_string(&nodedb_types::bytea_text::format_bytea_hex(b))
        }
        _ => json_string(&format!("{value:?}")),
    }
}

/// `text` as a JSON string, with quotes, backslashes and control
/// characters escaped.
fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn string_literal_with_brace_not_rewritten() {
        // `{ foo }` lives inside a string literal — must pass through unchanged.
        let sql = "SELECT func('{ foo }')";
        assert!(rewrite_object_literal_args(sql).is_none());
    }

    #[test]
    fn object_literal_in_function_rewritten() {
        let sql = "SELECT * FROM articles WHERE text_match(body, 'query', { fuzzy: true })";
        let result = rewrite_object_literal_args(sql).unwrap();
        assert!(result.contains("\"fuzzy\""), "got: {result}");
        assert!(!result.contains("{ fuzzy"), "got: {result}");
    }

    #[test]
    fn object_literal_with_quoted_keys_and_values_rewritten() {
        let sql = "SELECT f(x, { \"mode\": 'a}b)' }) FROM t";
        let result = rewrite_object_literal_args(sql).unwrap();
        assert_eq!(result, "SELECT f(x, '{\"mode\":\"a}b)\"}') FROM t");
    }
}
