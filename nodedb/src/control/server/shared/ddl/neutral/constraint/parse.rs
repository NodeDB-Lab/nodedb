// SPDX-License-Identifier: BUSL-1.1

//! Parsing helpers for constraint DDL: transition rules, predicates, expressions.
//!
//! Parse errors are the protocol-neutral [`DdlError`].

use nodedb_sql::parser::preprocess::lex::{
    find_ascii_case_insensitive, find_ascii_case_insensitive_from,
};

use crate::control::security::catalog::types::TransitionRule;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::ddl::sql_parse::resolve_name_token;

use super::support::err;

/// Parse transition rules from `TRANSITIONS ('a' -> 'b', 'b' -> 'c' BY ROLE 'role', ...)`.
///
/// Keywords match in any case. State values keep the case the author wrote,
/// because enforcement compares them with the stored column value exactly.
pub(super) fn parse_transitions(sql: &str) -> Result<Vec<TransitionRule>, DdlError> {
    let start = find_ascii_case_insensitive(sql, "TRANSITIONS")
        .ok_or_else(|| err("42601", "missing TRANSITIONS keyword"))?;
    let after = sql
        .get(start + "TRANSITIONS".len()..)
        .ok_or_else(|| err("42601", "TRANSITIONS requires (...)"))?;
    let paren_start = after
        .find('(')
        .ok_or_else(|| err("42601", "TRANSITIONS requires (...)"))?;
    let paren_end = after
        .rfind(')')
        .ok_or_else(|| err("42601", "missing closing ')' in TRANSITIONS"))?;
    let inner = after
        .get(paren_start + 1..paren_end)
        .ok_or_else(|| err("42601", "TRANSITIONS requires (...)"))?;

    let mut rules = Vec::new();
    for part in inner.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let rule = parse_single_transition(part)?;
        rules.push(rule);
    }

    if rules.is_empty() {
        return Err(err("42601", "TRANSITIONS must define at least one rule"));
    }

    Ok(rules)
}

/// Parse `'from' -> 'to'` or `'from' -> 'to' BY ROLE 'role'`.
fn parse_single_transition(s: &str) -> Result<TransitionRule, DdlError> {
    let (from_part, rest) = if let Some(pos) = s.find("->") {
        (&s[..pos], &s[pos + 2..])
    } else if let Some(pos) = s.find("→") {
        (&s[..pos], &s[pos + "→".len()..])
    } else {
        return Err(err(
            "42601",
            &format!("transition rule must contain '->' or '→': '{s}'"),
        ));
    };

    let from = from_part
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .to_string();

    let (to, required_role) = if let Some(by_pos) = find_ascii_case_insensitive(rest, "BY ROLE") {
        let to = rest[..by_pos]
            .trim()
            .trim_matches('\'')
            .trim_matches('"')
            .to_string();
        let role = rest[by_pos + "BY ROLE".len()..]
            .trim()
            .trim_matches('\'')
            .trim_matches('"')
            .to_string();
        (to, Some(role))
    } else {
        let to = rest.trim().trim_matches('\'').trim_matches('"').to_string();
        (to, None)
    };

    if from.is_empty() || to.is_empty() {
        return Err(err("42601", "transition rule: from and to values required"));
    }

    Ok(TransitionRule {
        from,
        to,
        required_role,
    })
}

/// Extract the parenthesized predicate/expression after the CHECK keyword.
///
/// Used by both TRANSITION CHECK and general CHECK constraints.
/// Finds `CHECK`, skips to `(`, extracts balanced content.
pub(super) fn extract_parenthesized_predicate(sql: &str) -> Result<String, DdlError> {
    extract_check_body(sql, "CHECK")
}

/// Extract balanced parenthesized content after a keyword.
///
/// Finds `keyword` in `sql`, then extracts the content between the next `(` and
/// its matching `)`, respecting nesting.
pub(super) fn extract_check_body(sql: &str, keyword: &str) -> Result<String, DdlError> {
    let kw_pos = find_ascii_case_insensitive(sql, keyword)
        .ok_or_else(|| err("42601", &format!("missing {keyword} keyword")))?;
    let after = &sql[kw_pos + keyword.len()..];

    let paren_start = after
        .find('(')
        .ok_or_else(|| err("42601", &format!("{keyword} requires (expression)")))?;

    let body = &after[paren_start + 1..];
    let mut depth = 1i32;
    let mut end = 0;
    for (i, ch) in body.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    end = i;
                    break;
                }
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Err(err(
            "42601",
            &format!("unmatched parentheses in {keyword} expression"),
        ));
    }

    let expr = body[..end].trim().to_string();
    if expr.is_empty() {
        return Err(err(
            "42601",
            &format!("{keyword} expression cannot be empty"),
        ));
    }

    Ok(expr)
}

/// Parse a transition check predicate string into a SqlExpr.
pub(super) fn parse_transition_predicate(
    s: &str,
) -> Result<crate::bridge::expr_eval::SqlExpr, DdlError> {
    use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

    let s = s.trim();
    if s.is_empty() {
        return Err(err("42601", "empty predicate"));
    }

    if let Some((left, right)) = split_top_level(s, " OR ") {
        let l = parse_transition_predicate(left)?;
        let r = parse_transition_predicate(right)?;
        return Ok(SqlExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::Or,
            right: Box::new(r),
        });
    }

    if let Some((left, right)) = split_top_level(s, " AND ") {
        let l = parse_transition_predicate(left)?;
        let r = parse_transition_predicate(right)?;
        return Ok(SqlExpr::BinaryOp {
            left: Box::new(l),
            op: BinaryOp::And,
            right: Box::new(r),
        });
    }

    if s.starts_with('(') && s.ends_with(')') {
        let inner = &s[1..s.len() - 1];
        let mut depth = 0i32;
        let mut all_inner = true;
        for (_, ch) in inner.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth < 0 {
                        all_inner = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if all_inner && depth == 0 {
            return parse_transition_predicate(inner);
        }
    }

    parse_simple_comparison(s)
}

/// Parse a simple comparison like `OLD.sealed = FALSE`, `NEW.amount >= OLD.amount`,
/// or `NEW.invoice_number NOT LIKE 'DRAFT-%'`.
fn parse_simple_comparison(s: &str) -> Result<crate::bridge::expr_eval::SqlExpr, DdlError> {
    use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

    for (kw, func, negated) in [
        ("NOT ILIKE", "ilike", true),
        ("NOT LIKE", "like", true),
        ("ILIKE", "ilike", false),
        ("LIKE", "like", false),
    ] {
        if let Some((left, right)) = split_on_keyword_operator(s, kw) {
            let l = parse_value_ref(left.trim())?;
            let r = parse_value_ref(right.trim())?;
            let call = SqlExpr::Function {
                name: func.to_string(),
                args: vec![l, r],
            };
            return Ok(if negated {
                SqlExpr::logical_not(call)
            } else {
                call
            });
        }
    }

    for (op_str, op) in &[
        ("!=", BinaryOp::NotEq),
        ("<>", BinaryOp::NotEq),
        (">=", BinaryOp::GtEq),
        ("<=", BinaryOp::LtEq),
        ("=", BinaryOp::Eq),
        (">", BinaryOp::Gt),
        ("<", BinaryOp::Lt),
    ] {
        if let Some((left, right)) = split_on_operator(s, op_str) {
            let l = parse_value_ref(left.trim())?;
            let r = parse_value_ref(right.trim())?;
            return Ok(SqlExpr::BinaryOp {
                left: Box::new(l),
                op: *op,
                right: Box::new(r),
            });
        }
    }

    Err(err(
        "42601",
        &format!("cannot parse transition predicate term: '{s}'"),
    ))
}

/// Split on a keyword operator (`LIKE`, `NOT LIKE`, `ILIKE`, `NOT ILIKE`)
/// outside single-quoted literals and parentheses, allowing arbitrary
/// whitespace between `NOT` and `LIKE`/`ILIKE` and permitting `(` or `'`
/// immediately after the keyword.
fn split_on_keyword_operator<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
    let words: Vec<&str> = kw.split_ascii_whitespace().collect();
    let bytes = s.as_bytes();
    let mut in_single_quote = false;
    let mut depth = 0i32;
    let mut chars = s.char_indices().peekable();
    while let Some((i, ch)) = chars.next() {
        if in_single_quote {
            if ch == '\'' {
                if matches!(chars.peek(), Some((_, '\''))) {
                    chars.next();
                } else {
                    in_single_quote = false;
                }
            }
            continue;
        }
        match ch {
            '\'' => in_single_quote = true,
            '(' => depth += 1,
            ')' => depth -= 1,
            _ if depth == 0 && i > 0 => {
                let prev = bytes[i - 1];
                if !(prev.is_ascii_whitespace() || prev == b')') {
                    continue;
                }
                if let Some(end) = match_keyword_sequence(s, i, &words) {
                    let next = bytes.get(end).copied();
                    let next_ok =
                        next.is_some_and(|b| b.is_ascii_whitespace() || b == b'(' || b == b'\'');
                    if next_ok {
                        return Some((&s[..i], &s[end..]));
                    }
                }
            }
            _ => {}
        }
    }
    None
}

fn match_keyword_sequence(s: &str, start: usize, words: &[&str]) -> Option<usize> {
    let bytes = s.as_bytes();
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
        if !s
            .get(pos..end)
            .is_some_and(|slice| slice.eq_ignore_ascii_case(word))
        {
            return None;
        }
        pos = end;
    }
    Some(pos)
}

/// Parse a value reference: `OLD.column`, `NEW.column`, `column`, literal.
fn parse_value_ref(s: &str) -> Result<crate::bridge::expr_eval::SqlExpr, DdlError> {
    use crate::bridge::expr_eval::SqlExpr;

    if let Some(col) = nodedb_types::strip_prefix_ascii_case_insensitive(s, "OLD.") {
        return Ok(SqlExpr::OldColumn(resolve_name_token(col)));
    }
    if let Some(col) = nodedb_types::strip_prefix_ascii_case_insensitive(s, "NEW.") {
        return Ok(SqlExpr::Column(resolve_name_token(col)));
    }

    if s.eq_ignore_ascii_case("TRUE") {
        return Ok(SqlExpr::Literal(nodedb_types::Value::Bool(true)));
    }
    if s.eq_ignore_ascii_case("FALSE") {
        return Ok(SqlExpr::Literal(nodedb_types::Value::Bool(false)));
    }
    if s.eq_ignore_ascii_case("NULL") {
        return Ok(SqlExpr::Literal(nodedb_types::Value::Null));
    }
    if (s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')) {
        let inner = &s[1..s.len() - 1];
        return Ok(SqlExpr::Literal(nodedb_types::Value::String(
            inner.to_string(),
        )));
    }
    if let Ok(i) = s.parse::<i64>() {
        return Ok(SqlExpr::Literal(nodedb_types::Value::Integer(i)));
    }
    if let Ok(f) = s.parse::<f64>() {
        return Ok(SqlExpr::Literal(nodedb_types::Value::Float(f)));
    }

    Ok(SqlExpr::Column(s.to_lowercase()))
}

/// Split a string at the top-level occurrence of `sep` (respecting parentheses).
fn split_top_level<'a>(s: &'a str, sep: &str) -> Option<(&'a str, &'a str)> {
    let mut depth = 0i32;
    for (i, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        if depth == 0 && find_ascii_case_insensitive_from(s, sep, i) == Some(i) {
            return Some((&s[..i], &s[i + sep.len()..]));
        }
    }
    None
}

/// Split on comparison operator, avoiding >= <= != <>.
fn split_on_operator<'a>(s: &'a str, op: &str) -> Option<(&'a str, &'a str)> {
    let mut start = 0;
    while let Some(pos) = s[start..].find(op) {
        let abs_pos = start + pos;
        if op == "=" && abs_pos > 0 {
            let prev = s.as_bytes()[abs_pos - 1];
            if prev == b'>' || prev == b'<' || prev == b'!' {
                start = abs_pos + op.len();
                continue;
            }
        }
        if op == ">" && abs_pos + 1 < s.len() && s.as_bytes()[abs_pos + 1] == b'=' {
            start = abs_pos + 2;
            continue;
        }
        if op == "<" && abs_pos + 1 < s.len() {
            let next = s.as_bytes()[abs_pos + 1];
            if next == b'=' || next == b'>' {
                start = abs_pos + 2;
                continue;
            }
        }
        return Some((&s[..abs_pos], &s[abs_pos + op.len()..]));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::expr_eval::{BinaryOp, SqlExpr};

    #[test]
    fn logical_separator_after_expanding_unicode_preserves_original_offsets() {
        let expr = parse_transition_predicate("OLD.ﬀﬀ = TRUE AND OLD.x = TRUE")
            .expect("transition predicate should parse");
        assert!(matches!(
            expr,
            SqlExpr::BinaryOp {
                op: BinaryOp::And,
                ..
            }
        ));
    }

    #[test]
    fn non_ascii_predicate_does_not_index_inside_utf8() {
        parse_transition_predicate("OLD.é = TRUE")
            .expect("non-ASCII transition predicate should parse");
    }

    #[test]
    fn transition_predicate_parses_like_and_ilike_variants() {
        let doc_expr = parse_transition_predicate(
            "OLD.status != 'draft' OR NEW.invoice_number NOT LIKE 'DRAFT-%'",
        )
        .expect("documented transition predicate should parse");
        assert!(matches!(
            doc_expr,
            SqlExpr::BinaryOp {
                op: BinaryOp::Or,
                ..
            }
        ));

        for (sql, negated, func) in [
            ("NEW.code LIKE 'INV-%'", false, "like"),
            ("NEW.code NOT LIKE 'DRAFT-%'", true, "like"),
            ("NEW.code ILIKE 'inv-%'", false, "ilike"),
            ("NEW.code NOT ILIKE 'draft-%'", true, "ilike"),
        ] {
            let expr = parse_transition_predicate(sql).expect(sql);
            if negated {
                let SqlExpr::Negate(inner) = expr else {
                    panic!("expected negated expression for {sql}, got {expr:?}");
                };
                let SqlExpr::Cast { expr: operand, .. } = *inner else {
                    panic!("expected bool cast inside Negate for {sql}, got {inner:?}");
                };
                assert!(matches!(
                    *operand,
                    SqlExpr::Function { ref name, ref args } if name == func && args.len() == 2
                ));
            } else {
                assert!(matches!(
                    expr,
                    SqlExpr::Function { ref name, ref args } if name == func && args.len() == 2
                ));
            }
        }
    }
}
