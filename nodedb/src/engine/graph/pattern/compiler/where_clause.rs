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
//!    - `<target> <op> <lit>` or `id(<binding>) <op> id(<binding>)`

use nodedb_sql::parser::preprocess::lex::{self, SqlSegment};
use nodedb_types::Value;

use super::super::ast::{ComparisonOp, WherePredicate, parse_id_call};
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
    let mut conjuncts = Vec::new();
    flatten_top_level_and(parse_or(trimmed)?, &mut conjuncts);
    Ok(conjuncts)
}

fn flatten_top_level_and(pred: WherePredicate, out: &mut Vec<WherePredicate>) {
    match pred {
        WherePredicate::And(parts) => {
            for part in parts {
                flatten_top_level_and(part, out);
            }
        }
        other => out.push(other),
    }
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
        return Ok(Some(match parse_target(text[..hits[0].0].trim())? {
            LhsTarget::Id(binding) => WherePredicate::IdIsNull {
                binding: binding.to_string(),
                negated,
            },
            LhsTarget::Field(binding, field) => WherePredicate::IsNull {
                binding,
                field,
                negated,
            },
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

    let target = parse_target(text[..start].trim())?;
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
    let coerce_words = matches!(target, LhsTarget::Field(_, _));
    let mut values = Vec::new();
    for item in split_top_level_commas(inner) {
        let item = item.trim();
        if item.is_empty() {
            return Err(bad(format!("MATCH: empty value in IN list '{rhs}'")));
        }
        values.push(parse_in_literal(item, coerce_words)?);
    }
    Ok(Some(match target {
        LhsTarget::Id(binding) => WherePredicate::IdInList {
            binding: binding.to_string(),
            values,
            negated,
        },
        LhsTarget::Field(binding, field) => WherePredicate::InList {
            binding,
            field,
            values,
            negated,
        },
    }))
}

fn parse_in_literal(item: &str, coerce_words: bool) -> crate::Result<Value> {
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
    Ok(if coerce_words {
        coerce_word_literal(item)
    } else {
        Value::String(item.to_string())
    })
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

enum LhsTarget<'a> {
    Id(&'a str),
    Field(String, String),
}

fn parse_target(lhs: &str) -> crate::Result<LhsTarget<'_>> {
    if let Some(binding) = parse_id_call(lhs) {
        return Ok(LhsTarget::Id(binding));
    }
    let (binding, field) = parse_lhs(lhs)?;
    Ok(LhsTarget::Field(binding, field))
}

fn parse_lhs(lhs: &str) -> crate::Result<(String, String)> {
    let is_name = |s: &str| !s.is_empty() && s.bytes().all(is_word_byte);
    match lhs.split_once('.') {
        Some((b, f)) if is_name(b) && is_name(f) => Ok((b.to_string(), f.to_string())),
        None if is_name(lhs) => Ok((lhs.to_string(), String::new())),
        _ => Err(bad(format!(
            "MATCH: WHERE left side must be <binding>, <binding>.<field>, or id(<binding>), \
             found '{lhs}'"
        ))),
    }
}

/// Parse a comparison predicate: `a.name = 'Alice'`, `a.age > 25`, `id(r) = 'e1'`.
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
    match parse_target(lhs)? {
        LhsTarget::Id(binding) => {
            if rhs.eq_ignore_ascii_case("NULL") {
                return Ok(WherePredicate::IdNullComparison {
                    binding: binding.to_string(),
                    op,
                });
            }
            let (value, rhs_is_id) = parse_id_rhs(rhs)?;
            Ok(WherePredicate::Id {
                binding: binding.to_string(),
                op,
                value,
                rhs_is_id,
            })
        }
        LhsTarget::Field(binding, field) => {
            if rhs.eq_ignore_ascii_case("NULL") {
                return Ok(WherePredicate::NullComparison { binding, field, op });
            }
            let value = parse_rhs_literal(rhs)?;
            Ok(make_value_cmp(binding, field, op, value))
        }
    }
}

fn parse_rhs_literal(rhs: &str) -> crate::Result<String> {
    let literal = if rhs.starts_with('\'') {
        single_quoted(rhs)
    } else if let Some(rest) = rhs.strip_prefix('"') {
        rest.strip_suffix('"')
            .filter(|inner| !inner.contains('"'))
            .map(str::to_string)
    } else {
        (!rhs.is_empty() && !rhs.contains(char::is_whitespace) && !rhs.contains(['(', ')', ',']))
            .then(|| rhs.to_string())
    };
    literal.ok_or_else(|| {
        bad(format!(
            "MATCH: WHERE value must be one literal or word, found '{rhs}'"
        ))
    })
}

fn parse_id_rhs(rhs: &str) -> crate::Result<(String, bool)> {
    if !rhs.starts_with('\'')
        && !rhs.starts_with('"')
        && let Some(other) = parse_id_call(rhs)
    {
        return Ok((other.to_string(), true));
    }
    Ok((parse_rhs_literal(rhs)?, false))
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
