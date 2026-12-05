// SPDX-License-Identifier: BUSL-1.1

//! Boolean WHERE expression parser for Cypher `MATCH` queries.
//!
//! Precedence from lowest to highest:
//! 1. `OR`
//! 2. `AND`
//! 3. unary `NOT` / `NOT EXISTS { MATCH ... }`
//! 4. parenthesized groups `( ... )` and atomic predicates:
//!    - `<target> IS [NOT] NULL`
//!    - `<target> [NOT] IN (<lit>, ...)`
//!    - `<target> <op> <lit>`

use nodedb_sql::parser::preprocess::lex::{self, SqlSegment};
use nodedb_types::Value;

use super::super::ast::{ComparisonOp, WherePredicate};
use super::helpers::{
    bad, find_keyword_all, find_top_level_operator, is_word_byte, single_quoted,
    split_top_level_commas, split_top_level_keyword, top_level_mask,
};
use super::parse_match_clauses;

/// Parse the WHERE section into top-level `AND` conjuncts.
pub(super) fn parse_where(text: &str) -> crate::Result<Vec<WherePredicate>> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(bad("MATCH: WHERE needs a predicate"));
    }
    check_balanced_delimiters(trimmed)?;
    split_top_level_keyword(trimmed, "AND")
        .into_iter()
        .map(|part| {
            let part = part.trim();
            if part.is_empty() {
                return Err(bad("MATCH: empty predicate next to AND in WHERE"));
            }
            parse_or(part)
        })
        .collect()
}

fn check_balanced_delimiters(text: &str) -> crate::Result<()> {
    let mut stack: Vec<u8> = Vec::new();
    for segment in lex::segments(text) {
        let SqlSegment::Text(t) = segment else {
            continue;
        };
        for b in t.bytes() {
            match b {
                b'(' => stack.push(b')'),
                b'[' => stack.push(b']'),
                b'{' => stack.push(b'}'),
                b')' | b']' | b'}' if stack.pop() != Some(b) => {
                    return Err(bad(format!(
                        "MATCH: unbalanced delimiters in WHERE: '{text}'"
                    )));
                }
                _ => {}
            }
        }
    }
    if !stack.is_empty() {
        return Err(bad(format!(
            "MATCH: unbalanced delimiters in WHERE: '{text}'"
        )));
    }
    Ok(())
}

fn parse_or(text: &str) -> crate::Result<WherePredicate> {
    let parts = split_top_level_keyword(text, "OR");
    if parts.len() == 1 {
        return parse_and(parts[0].trim());
    }
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let part = part.trim();
        if part.is_empty() {
            return Err(bad("MATCH: empty predicate next to OR in WHERE"));
        }
        out.push(parse_and(part)?);
    }
    Ok(WherePredicate::Or(out))
}

fn parse_and(text: &str) -> crate::Result<WherePredicate> {
    let parts = split_top_level_keyword(text, "AND");
    if parts.len() == 1 {
        return parse_not(parts[0].trim());
    }
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let part = part.trim();
        if part.is_empty() {
            return Err(bad("MATCH: empty predicate next to AND in WHERE"));
        }
        out.push(parse_not(part)?);
    }
    Ok(WherePredicate::And(out))
}

fn parse_not(text: &str) -> crate::Result<WherePredicate> {
    let text = text.trim();
    if text.is_empty() {
        return Err(bad("MATCH: empty predicate in WHERE"));
    }
    let mask = top_level_mask(text);
    if let Some(&(0, end)) = find_keyword_all(text, &mask, "NOT EXISTS").first() {
        return parse_not_exists(text[end..].trim());
    }
    if let Some(&(0, end)) = find_keyword_all(text, &mask, "NOT").first() {
        let rest = text[end..].trim();
        if rest.is_empty() {
            return Err(bad("MATCH: NOT needs a predicate in WHERE"));
        }
        return Ok(WherePredicate::Not(Box::new(parse_not(rest)?)));
    }
    parse_primary(text, &mask)
}

fn parse_primary(text: &str, mask: &[bool]) -> crate::Result<WherePredicate> {
    if is_single_outer_group(text, mask, '(', ')') {
        let inner = text[1..text.len() - 1].trim();
        if inner.is_empty() {
            return Err(bad("MATCH: empty parentheses () in WHERE"));
        }
        return parse_or(inner);
    }
    parse_atom(text, mask)
}

fn is_single_outer_group(text: &str, mask: &[bool], open: char, close: char) -> bool {
    text.len() >= 2
        && text.starts_with(open)
        && text.ends_with(close)
        && mask[1..text.len() - 1].iter().all(|top| !top)
}

fn parse_atom(text: &str, mask: &[bool]) -> crate::Result<WherePredicate> {
    if let Some(pred) = try_parse_is_null(text, mask)? {
        return Ok(pred);
    }
    if let Some(pred) = try_parse_in_list(text, mask)? {
        return Ok(pred);
    }
    parse_comparison_predicate(text)
}

fn try_parse_is_null(text: &str, mask: &[bool]) -> crate::Result<Option<WherePredicate>> {
    for (kw, negated) in [("IS NOT NULL", true), ("IS NULL", false)] {
        let hits = find_keyword_all(text, mask, kw);
        if hits.is_empty() {
            continue;
        }
        if hits.len() > 1 || !text[hits[0].1..].trim().is_empty() {
            return Err(bad(format!("MATCH: invalid {kw} predicate '{text}'")));
        }
        let (binding, field) = parse_lhs(text[..hits[0].0].trim())?;
        return Ok(Some(WherePredicate::IsNull {
            binding,
            field,
            negated,
        }));
    }
    Ok(None)
}

fn try_parse_in_list(text: &str, mask: &[bool]) -> crate::Result<Option<WherePredicate>> {
    let not_in = find_keyword_all(text, mask, "NOT IN");
    let plain_in = find_keyword_all(text, mask, "IN");
    let (start, end, negated) = if let Some(&(s, e)) = not_in.first() {
        if not_in.len() > 1 {
            return Err(bad(format!("MATCH: invalid NOT IN predicate '{text}'")));
        }
        (s, e, true)
    } else if let Some(&(s, e)) = plain_in.first() {
        if plain_in.len() > 1 {
            return Err(bad(format!("MATCH: invalid IN predicate '{text}'")));
        }
        (s, e, false)
    } else {
        return Ok(None);
    };

    let (binding, field) = parse_lhs(text[..start].trim())?;
    let rhs = text[end..].trim();
    let rhs_mask = top_level_mask(rhs);
    if !is_single_outer_group(rhs, &rhs_mask, '(', ')') {
        return Err(bad(format!(
            "MATCH: IN requires parenthesized literal list, found '{rhs}'"
        )));
    }
    let inner = rhs[1..rhs.len() - 1].trim();
    if inner.is_empty() {
        return Err(bad("MATCH: IN (...) needs at least one value"));
    }
    let mut values = Vec::new();
    for item in split_top_level_commas(inner) {
        let item = item.trim();
        if item.is_empty() {
            return Err(bad(format!("MATCH: empty value in IN list '{rhs}'")));
        }
        values.push(parse_in_literal(item)?);
    }
    Ok(Some(WherePredicate::InList {
        binding,
        field,
        values,
        negated,
    }))
}

fn parse_in_literal(item: &str) -> crate::Result<Value> {
    if item.starts_with('\'') {
        return single_quoted(item).map(Value::String).ok_or_else(|| {
            bad(format!(
                "MATCH: invalid string literal in IN list: '{item}'"
            ))
        });
    }
    if let Some(rest) = item.strip_prefix('"') {
        return rest
            .strip_suffix('"')
            .filter(|inner| !inner.contains('"'))
            .map(|s| Value::String(s.to_string()))
            .ok_or_else(|| {
                bad(format!(
                    "MATCH: invalid quoted literal in IN list: '{item}'"
                ))
            });
    }
    if item.contains(char::is_whitespace) || item.contains(['(', ')', ',']) {
        return Err(bad(format!(
            "MATCH: IN list element must be one literal or NULL, found '{item}'"
        )));
    }
    if item.eq_ignore_ascii_case("NULL") {
        return Ok(Value::Null);
    }
    Ok(coerce_word_literal(item))
}

fn coerce_word_literal(raw: &str) -> Value {
    if let Ok(i) = raw.parse::<i64>() {
        Value::Integer(i)
    } else if let Ok(f) = raw.parse::<f64>() {
        Value::Float(f)
    } else if let Ok(b) = raw.parse::<bool>() {
        Value::Bool(b)
    } else {
        Value::String(raw.to_string())
    }
}

/// Parse `{ MATCH ... }` after `NOT EXISTS`. The braces must enclose the
/// whole rest of the predicate and hold exactly one MATCH clause.
fn parse_not_exists(rest: &str) -> crate::Result<WherePredicate> {
    let mask = top_level_mask(rest);
    if !is_single_outer_group(rest, &mask, '{', '}') {
        return Err(bad(format!(
            "MATCH: NOT EXISTS requires {{ MATCH ... }}, found '{rest}'"
        )));
    }
    let mut inner = parse_match_clauses(rest[1..rest.len() - 1].trim())?;
    if inner.len() != 1 {
        return Err(bad(format!(
            "MATCH: NOT EXISTS takes exactly one MATCH clause, found {}",
            inner.len()
        )));
    }
    let sub_pattern = inner.remove(0);
    Ok(WherePredicate::NotExists { sub_pattern })
}

fn parse_lhs(lhs: &str) -> crate::Result<(String, String)> {
    let is_name = |s: &str| !s.is_empty() && s.bytes().all(is_word_byte);
    match lhs.split_once('.') {
        Some((b, f)) if is_name(b) && is_name(f) => Ok((b.to_string(), f.to_string())),
        None if is_name(lhs) => Ok((lhs.to_string(), String::new())),
        _ => Err(bad(format!(
            "MATCH: WHERE left side must be <binding> or <binding>.<field>, found '{lhs}'"
        ))),
    }
}

/// Parse a comparison predicate: `a.name = 'Alice'`, `a.age > 25`, `a = 'n0'`.
fn parse_comparison_predicate(text: &str) -> crate::Result<WherePredicate> {
    let (pos, op_str) = find_top_level_operator(text).ok_or_else(|| {
        bad(format!(
            "MATCH: unsupported WHERE predicate '{text}'; expected \
             <binding>[.<field>] <op> <value> or NOT EXISTS {{ MATCH ... }}"
        ))
    })?;
    let op = match op_str {
        "<=" => ComparisonOp::Lte,
        ">=" => ComparisonOp::Gte,
        "<>" | "!=" => ComparisonOp::Neq,
        "<" => ComparisonOp::Lt,
        ">" => ComparisonOp::Gt,
        _ => ComparisonOp::Eq,
    };
    let lhs = text[..pos].trim();
    let rhs = text[pos + op_str.len()..].trim();
    let (binding, field) = parse_lhs(lhs)?;

    if rhs.starts_with('\'') {
        let value = single_quoted(rhs).ok_or_else(|| {
            bad(format!(
                "MATCH: WHERE value must be one literal or word, found '{rhs}'"
            ))
        })?;
        return Ok(make_value_cmp(binding, field, op, value));
    }
    if let Some(rest) = rhs.strip_prefix('"') {
        let value = rest
            .strip_suffix('"')
            .filter(|inner| !inner.contains('"'))
            .map(str::to_string)
            .ok_or_else(|| {
                bad(format!(
                    "MATCH: WHERE value must be one literal or word, found '{rhs}'"
                ))
            })?;
        return Ok(make_value_cmp(binding, field, op, value));
    }

    if rhs.is_empty() || rhs.contains(char::is_whitespace) || rhs.contains(['(', ')', ',']) {
        return Err(bad(format!(
            "MATCH: WHERE value must be one literal or word, found '{rhs}'"
        )));
    }
    if rhs.eq_ignore_ascii_case("NULL") {
        return Ok(WherePredicate::NullComparison { binding, field, op });
    }
    Ok(make_value_cmp(binding, field, op, rhs.to_string()))
}

fn make_value_cmp(
    binding: String,
    field: String,
    op: ComparisonOp,
    value: String,
) -> WherePredicate {
    if op == ComparisonOp::Eq {
        WherePredicate::Equals {
            binding,
            field,
            value,
        }
    } else {
        WherePredicate::Comparison {
            binding,
            field,
            op,
            value,
        }
    }
}

#[cfg(test)]
#[path = "where_clause_tests.rs"]
mod tests;
