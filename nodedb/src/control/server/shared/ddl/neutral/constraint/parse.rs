// SPDX-License-Identifier: BUSL-1.1

//! Parsing helpers for constraint DDL: transition rules, predicates, expressions.
//!
//! Parse errors are the protocol-neutral [`DdlError`].

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use crate::control::security::catalog::types::TransitionRule;
use crate::control::server::shared::ddl::result::DdlError;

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

/// Parse a transition check predicate string into a SqlExpr via the shared
/// SQL expression parser (`nodedb_query::expr_parse::parse_transition_expr`).
pub(super) fn parse_transition_predicate(
    s: &str,
) -> Result<crate::bridge::expr_eval::SqlExpr, DdlError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(err("42601", "empty predicate"));
    }
    nodedb_query::expr_parse::parse_transition_expr(s).map_err(|e| err("42601", &e.to_string()))
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
