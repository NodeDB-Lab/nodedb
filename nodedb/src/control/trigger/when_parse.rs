// SPDX-License-Identifier: BUSL-1.1

//! WHEN clause condition parser for trigger binary fast-reject.
//!
//! Parses simple WHEN predicates of the form `NEW.field OP value` or
//! `OLD.field OP value` into a `(WhenTarget, ScanFilter)` pair.
//!
//! The caller can then call `filter.matches_binary(raw_bytes, crs)` on the raw
//! MessagePack row bytes to reject non-matching rows before full HashMap decode.
//!
//! Supported patterns:
//! - `NEW.field = 'value'`  / `NEW.field = 42`
//! - `NEW.field != 'value'` / `NEW.field <> 'value'`
//! - `NEW.field > 42`       / `NEW.field >= 42`
//! - `NEW.field < 42`       / `NEW.field <= 42`
//! - `NEW.field IS NULL`    / `NEW.field IS NOT NULL`
//! - Same with `OLD.` prefix

use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive_from;
use nodedb_types::Value;

/// Which row side the WHEN condition targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenTarget {
    New,
    Old,
}

/// Parse a WHEN condition that may contain `AND`-joined simple predicates.
///
/// Returns `None` if any part is too complex. All parts must target the same
/// side (NEW or OLD). For single predicates, returns a one-element Vec.
pub fn try_parse_when_to_filters(condition: &str) -> Option<(WhenTarget, Vec<ScanFilter>)> {
    // Split on " AND " (case-insensitive).
    let parts: Vec<&str> = split_and(condition);
    if parts.is_empty() {
        return None;
    }

    let mut target: Option<WhenTarget> = None;
    let mut filters = Vec::with_capacity(parts.len());

    for part in &parts {
        let (t, f) = try_parse_when_to_filter(part)?;
        if let Some(prev) = target
            && prev != t
        {
            return None; // Mixed NEW/OLD targets — not supported.
        }
        target = Some(t);
        filters.push(f);
    }

    Some((target?, filters))
}

/// Split a string on case-insensitive ` AND ` boundaries.
fn split_and(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    while let Some(position) = find_ascii_case_insensitive_from(s, " AND ", start) {
        parts.push(s[start..position].trim());
        start = position + 5; // " AND " is 5 ASCII bytes
    }
    parts.push(s[start..].trim());
    parts.retain(|p| !p.is_empty());
    parts
}

/// Parse a simple WHEN condition string into a `(WhenTarget, ScanFilter)`.
///
/// Returns `None` if the condition is too complex to represent as a single
/// `ScanFilter` (compound expressions, subqueries, etc.) — the caller must
/// fall back to the full decode + substitute path.
pub fn try_parse_when_to_filter(condition: &str) -> Option<(WhenTarget, ScanFilter)> {
    let s = condition.trim();

    // Determine prefix: NEW. or OLD.
    let (target, rest) = if let Some(r) = strip_prefix_ci(s, "NEW.") {
        (WhenTarget::New, r)
    } else {
        let r = strip_prefix_ci(s, "OLD.")?;
        (WhenTarget::Old, r)
    };

    // IS NULL / IS NOT NULL (checked before general operator split)
    if let Some(field) = strip_suffix_ci(rest, " IS NOT NULL") {
        let field = field.trim();
        if is_simple_identifier(field) {
            return Some((
                target,
                ScanFilter {
                    field: field.to_string(),
                    op: FilterOp::IsNotNull,
                    value: Value::Null,
                    clauses: vec![],
                    expr: None,
                },
            ));
        }
        return None;
    }
    if let Some(field) = strip_suffix_ci(rest, " IS NULL") {
        let field = field.trim();
        if is_simple_identifier(field) {
            return Some((
                target,
                ScanFilter {
                    field: field.to_string(),
                    op: FilterOp::IsNull,
                    value: Value::Null,
                    clauses: vec![],
                    expr: None,
                },
            ));
        }
        return None;
    }

    // General: FIELD OP VALUE
    // Split on first occurrence of a multi-char operator, then single-char.
    let ops: &[(&str, FilterOp)] = &[
        ("!=", FilterOp::Ne),
        ("<>", FilterOp::Ne),
        (">=", FilterOp::Gte),
        ("<=", FilterOp::Lte),
        (">", FilterOp::Gt),
        ("<", FilterOp::Lt),
        ("=", FilterOp::Eq),
    ];

    for (op_str, op) in ops {
        // Find op_str in rest (case-sensitive; SQL operators are ASCII symbols)
        if let Some(pos) = rest.find(op_str) {
            let field = rest[..pos].trim();
            let value_str = rest[pos + op_str.len()..].trim();
            if !is_simple_identifier(field) {
                return None;
            }
            let value = parse_value(value_str)?;
            return Some((
                target,
                ScanFilter {
                    field: field.to_string(),
                    op: *op,
                    value,
                    clauses: vec![],
                    expr: None,
                },
            ));
        }
    }

    None
}

/// Strip a case-insensitive prefix and return the remainder.
fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    nodedb_types::strip_prefix_ascii_case_insensitive(s, prefix)
}

fn strip_suffix_ci<'a>(s: &'a str, suffix: &str) -> Option<&'a str> {
    let start = s.len().checked_sub(suffix.len())?;
    s.get(start..)
        .filter(|tail| tail.eq_ignore_ascii_case(suffix))
        .and_then(|_| s.get(..start))
}

/// Return true if `s` is a simple SQL identifier (letters, digits, underscores).
fn is_simple_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}

/// Parse a SQL literal value into a `nodedb_types::Value`.
///
/// Handles:
/// - Single-quoted strings: `'hello'`  → `Value::String`
/// - Integer literals: `42`, `-7`      → `Value::Integer`
/// - Float literals: `3.14`, `-0.5`    → `Value::Float`
/// - NULL (case-insensitive)           → `Value::Null`
/// - Boolean: TRUE / FALSE             → `Value::Bool`
fn parse_value(s: &str) -> Option<Value> {
    // NULL
    if s.eq_ignore_ascii_case("NULL") {
        return Some(Value::Null);
    }

    // Boolean
    if s.eq_ignore_ascii_case("TRUE") {
        return Some(Value::Bool(true));
    }
    if s.eq_ignore_ascii_case("FALSE") {
        return Some(Value::Bool(false));
    }

    // Quoted string: 'text' (unescaping SQL `''`) or "text"
    if let Some(unescaped) = parse_quoted_string(s, '\'').or_else(|| parse_quoted_string(s, '"')) {
        return Some(Value::String(unescaped));
    }

    // Integer
    if let Ok(n) = s.parse::<i64>() {
        return Some(Value::Integer(n));
    }

    // Float
    if let Ok(f) = s.parse::<f64>() {
        return Some(Value::Float(f));
    }

    None
}

/// Parse a single quoted literal, unescaping doubled quotes (`''` or `""`).
/// Returns `None` if unterminated or if trailing characters follow the closing quote.
fn parse_quoted_string(s: &str, quote: char) -> Option<String> {
    let rest = s.strip_prefix(quote)?;
    let mut chars = rest.chars().peekable();
    let mut out = String::with_capacity(rest.len());
    while let Some(ch) = chars.next() {
        if ch == quote {
            if chars.peek() == Some(&quote) {
                chars.next();
                out.push(quote);
                continue;
            }
            return chars.next().is_none().then_some(out);
        }
        out.push(ch);
    }
    None
}

#[cfg(test)]
#[path = "when_parse_tests.rs"]
mod tests;
