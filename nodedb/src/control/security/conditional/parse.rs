// SPDX-License-Identifier: BUSL-1.1

//! The single SQL → [`GrantCondition`] parser.
//!
//! `GRANT SCOPE` has no typed AST: `nodedb-sql`'s grant parser returns `None`
//! for it on purpose, and the whole family (`GRANT` / `REVOKE` / `RENEW` /
//! `SHOW SCOPE GRANTS`, with their `EXPIRES` / `GRACE PERIOD` / `ON EXPIRE`
//! clauses) is parsed from the raw token slice by the neutral scope DDL
//! handlers. The condition clauses are part of that same statement and
//! produce a `GrantCondition`, a type this crate owns — so they are parsed
//! here, beside the rest of the statement, and nowhere else.
//!
//! Grammar (clauses may appear in any order, interleaved with the expiry
//! clauses this parser skips over):
//!
//! ```sql
//! WHEN BETWEEN '09:00' AND '17:00' [ON WEEKDAYS | ON WEEKENDS | ON ALL]
//! REQUIRE MFA
//! REQUIRE IP IN ('10.0.0.0/8', '192.168.0.0/16')
//! REQUIRE STEP_UP [<seconds>]
//! REQUIRE DEVICE_TRUST
//! ```
//!
//! Malformed clauses are rejected at DDL time rather than silently dropped:
//! a condition that failed to parse would leave a grant looking conditional
//! while applying unconditionally.

use crate::control::security::net::Cidr;
use crate::control::security::time::parse_duration_secs;

use super::condition::{DEFAULT_STEP_UP_SECS, GrantCondition, WEEKDAYS, WEEKENDS};

/// Hours in a day; the exclusive end of a full-day window.
const HOURS_PER_DAY: u8 = 24;

/// Keywords that open a clause of the `GRANT SCOPE` statement. A token from
/// this set terminates an optional-argument lookahead (so `REQUIRE STEP_UP
/// EXPIRES 99` reads as a defaulted step-up followed by an expiry clause,
/// not as a step-up with a garbage interval).
const CLAUSE_KEYWORDS: [&str; 5] = ["WHEN", "REQUIRE", "EXPIRES", "GRACE", "ON"];

/// Parse every condition clause out of the `GRANT SCOPE` clause tail, the
/// tokens after the grantee.
///
/// The tail holds condition and expiry clauses only. Any other token is
/// refused: a misspelled `WHEN` or `REQUIRE` must not leave the grant
/// unconditional.
pub fn parse_conditions(tokens: &[&str]) -> crate::Result<Vec<GrantCondition>> {
    let tokens = &without_terminator(tokens)[..];
    let mut conditions = Vec::new();
    let mut i = 0;

    while i < tokens.len() {
        if keyword_is(tokens[i], "WHEN") {
            let (condition, next) = parse_temporal(tokens, i)?;
            conditions.push(condition);
            i = next;
        } else if keyword_is(tokens[i], "REQUIRE") {
            let (condition, next) = parse_requirement(tokens, i)?;
            conditions.push(condition);
            i = next;
        } else {
            i = skip_expiry_clause(tokens, i)?;
        }
    }

    Ok(conditions)
}

/// `tokens` without the semicolons that close the statement.
pub fn without_terminator<'a>(tokens: &[&'a str]) -> Vec<&'a str> {
    let mut tokens = tokens.to_vec();
    while let Some(last) = tokens.pop() {
        let last = last.trim_end_matches(';');
        if !last.is_empty() {
            tokens.push(last);
            break;
        }
    }
    tokens
}

/// Check the expiry clause that starts at `start` and return the index past
/// it. The grant handler reads the clause values.
fn skip_expiry_clause(tokens: &[&str], start: usize) -> crate::Result<usize> {
    let word = tokens[start];
    if keyword_is(word, "EXPIRES") {
        let at = token_at(tokens, start + 1, "EXPIRES <timestamp>")?;
        if at.trim_matches('\'').parse::<u64>().is_err() {
            return Err(condition_error(format!(
                "EXPIRES {at}: expected a Unix timestamp in seconds"
            )));
        }
        return Ok(start + 2);
    }
    if keyword_is(word, "GRACE") {
        expect_keyword(tokens, start + 1, "PERIOD")?;
        let period = token_at(tokens, start + 2, "GRACE PERIOD <duration>")?;
        if parse_duration_secs(period).is_none() {
            return Err(condition_error(format!(
                "GRACE PERIOD {period}: expected a duration such as 7d or 24h"
            )));
        }
        return Ok(start + 3);
    }
    if keyword_is(word, "ON") {
        expect_keyword(tokens, start + 1, "EXPIRE")?;
        let action = token_at(tokens, start + 2, "ON EXPIRE <REVOKE ALL | GRANT SCOPE>")?;
        if keyword_is(action, "REVOKE") {
            expect_keyword(tokens, start + 3, "ALL")?;
            return Ok(start + 4);
        }
        expect_keyword(tokens, start + 2, "GRANT")?;
        expect_keyword(tokens, start + 3, "SCOPE")?;
        token_at(tokens, start + 4, "ON EXPIRE GRANT SCOPE '<name>'")?;
        return Ok(start + 5);
    }
    Err(condition_error(format!(
        "unexpected {word}: expected WHEN, REQUIRE, EXPIRES, GRACE PERIOD, or ON EXPIRE"
    )))
}

/// `WHEN BETWEEN '<start>' AND '<end>' [ON <day selector>]`, starting at the
/// `WHEN` token. Returns the condition and the index just past the clause.
fn parse_temporal(tokens: &[&str], start: usize) -> crate::Result<(GrantCondition, usize)> {
    expect_keyword(tokens, start + 1, "BETWEEN")?;
    let start_hour = parse_hour(token_at(tokens, start + 2, "WHEN BETWEEN <start time>")?)?;
    expect_keyword(tokens, start + 3, "AND")?;
    let end_hour = parse_hour(token_at(
        tokens,
        start + 4,
        "WHEN BETWEEN ... AND <end time>",
    )?)?;

    if start_hour >= HOURS_PER_DAY {
        return Err(condition_error(
            "WHEN BETWEEN: start hour must be between 00 and 23",
        ));
    }
    if end_hour == 0 || end_hour > HOURS_PER_DAY {
        return Err(condition_error(
            "WHEN BETWEEN: end hour must be between 01 and 24",
        ));
    }
    if start_hour == end_hour {
        return Err(condition_error(
            "WHEN BETWEEN: start and end hour are equal, so the window is never open",
        ));
    }

    let mut next = start + 5;
    let mut days = Vec::new();
    // `ON` here is ambiguous with the statement's own `ON EXPIRE` clause, so
    // only consume it when a day selector follows.
    if tokens
        .get(next)
        .is_some_and(|token| keyword_is(token, "ON"))
        && let Some(selector) = tokens.get(next + 1)
        && !keyword_is(selector, "EXPIRE")
    {
        days = parse_day_selector(selector)?;
        next += 2;
    }

    Ok((
        GrantCondition::Temporal {
            start_hour,
            end_hour,
            days,
        },
        next,
    ))
}

/// `REQUIRE <MFA | IP IN (...) | STEP_UP [secs] | DEVICE_TRUST>`, starting at
/// the `REQUIRE` token.
fn parse_requirement(tokens: &[&str], start: usize) -> crate::Result<(GrantCondition, usize)> {
    let kind = token_at(
        tokens,
        start + 1,
        "REQUIRE <MFA | IP | STEP_UP | DEVICE_TRUST>",
    )?;

    if keyword_is(kind, "MFA") {
        return Ok((GrantCondition::RequireMfa, start + 2));
    }
    if keyword_is(kind, "DEVICE_TRUST") {
        return Ok((GrantCondition::RequireDeviceTrust, start + 2));
    }
    if keyword_is(kind, "STEP_UP") {
        return parse_step_up(tokens, start);
    }
    if keyword_is(kind, "IP") {
        return parse_require_ip(tokens, start);
    }

    Err(condition_error(format!(
        "REQUIRE {kind}: expected MFA, IP, STEP_UP, or DEVICE_TRUST"
    )))
}

/// `REQUIRE STEP_UP [<seconds>]`. An omitted interval defaults to
/// [`DEFAULT_STEP_UP_SECS`]. A token that is neither an interval nor the next
/// clause is refused: defaulting it would weaken the condition.
fn parse_step_up(tokens: &[&str], start: usize) -> crate::Result<(GrantCondition, usize)> {
    match tokens.get(start + 2) {
        Some(word) if !is_clause_keyword(word) => {
            let max_age_secs = word.parse::<u64>().map_err(|_| {
                condition_error(format!(
                    "REQUIRE STEP_UP {word}: expected a number of seconds"
                ))
            })?;
            Ok((GrantCondition::StepUpAuth { max_age_secs }, start + 3))
        }
        _ => Ok((
            GrantCondition::StepUpAuth {
                max_age_secs: DEFAULT_STEP_UP_SECS,
            },
            start + 2,
        )),
    }
}

/// `REQUIRE IP IN ('<cidr>'[, '<cidr>']...)`. The CIDR list is validated
/// here so a typo is a DDL error instead of a grant that silently never
/// applies.
fn parse_require_ip(tokens: &[&str], start: usize) -> crate::Result<(GrantCondition, usize)> {
    expect_keyword(tokens, start + 2, "IN")?;

    let mut list = String::new();
    let mut cursor = start + 3;
    let mut closed = false;
    while let Some(token) = tokens.get(cursor) {
        if !list.is_empty() {
            list.push(' ');
        }
        list.push_str(token);
        cursor += 1;
        if token.ends_with(')') {
            closed = true;
            break;
        }
    }
    if !closed {
        return Err(condition_error(
            "REQUIRE IP IN: expected a parenthesized CIDR list, e.g. ('10.0.0.0/8')",
        ));
    }

    let inner = list
        .strip_prefix('(')
        .and_then(|rest| rest.strip_suffix(')'))
        .ok_or_else(|| {
            condition_error(
                "REQUIRE IP IN: expected a parenthesized CIDR list, e.g. ('10.0.0.0/8')",
            )
        })?;

    let mut allowed_cidrs = Vec::new();
    for entry in inner.split(',') {
        let cidr = entry.trim().trim_matches('\'').trim();
        if cidr.is_empty() {
            continue;
        }
        if Cidr::parse(cidr).is_none() {
            return Err(condition_error(format!(
                "REQUIRE IP IN: '{cidr}' is not a valid IP address or CIDR range"
            )));
        }
        allowed_cidrs.push(cidr.to_string());
    }
    if allowed_cidrs.is_empty() {
        return Err(condition_error(
            "REQUIRE IP IN: the CIDR list is empty, so the grant could never apply",
        ));
    }

    Ok((GrantCondition::RequireIp { allowed_cidrs }, cursor))
}

/// `WEEKDAYS` / `WEEKENDS` / `ALL` → the days a temporal window covers.
fn parse_day_selector(selector: &str) -> crate::Result<Vec<u8>> {
    let bare = selector.trim_matches('\'');
    if bare.eq_ignore_ascii_case("WEEKDAYS") {
        Ok(WEEKDAYS.to_vec())
    } else if bare.eq_ignore_ascii_case("WEEKENDS") {
        Ok(WEEKENDS.to_vec())
    } else if bare.eq_ignore_ascii_case("ALL") {
        Ok(Vec::new())
    } else {
        Err(condition_error(format!(
            "WHEN ... ON {bare}: expected WEEKDAYS, WEEKENDS, or ALL"
        )))
    }
}

/// Parse `'HH'` or `'HH:MM'` into its hour. Minutes are validated but not
/// retained — the window granularity is one hour.
fn parse_hour(token: &str) -> crate::Result<u8> {
    let bare = token.trim_matches('\'');
    let mut segments = bare.split(':');
    let hour = segments
        .next()
        .and_then(|h| h.parse::<u8>().ok())
        .ok_or_else(|| condition_error("WHEN BETWEEN: times must be written 'HH' or 'HH:MM'"))?;
    if let Some(minutes) = segments.next() {
        let parsed = minutes
            .parse::<u8>()
            .map_err(|_| condition_error("WHEN BETWEEN: times must be written 'HH' or 'HH:MM'"))?;
        if parsed >= 60 {
            return Err(condition_error("WHEN BETWEEN: minutes must be 00-59"));
        }
    }
    if segments.next().is_some() {
        return Err(condition_error(
            "WHEN BETWEEN: times must be written 'HH' or 'HH:MM'",
        ));
    }
    Ok(hour)
}

/// Fetch the token at `index`, erroring with the expected shape when the
/// statement ends first.
fn token_at<'a>(tokens: &[&'a str], index: usize, expected: &str) -> crate::Result<&'a str> {
    tokens
        .get(index)
        .copied()
        .ok_or_else(|| condition_error(format!("expected {expected}")))
}

/// Require the token at `index` to be `keyword`.
fn expect_keyword(tokens: &[&str], index: usize, keyword: &str) -> crate::Result<()> {
    let token = token_at(tokens, index, keyword)?;
    if keyword_is(token, keyword) {
        Ok(())
    } else {
        Err(condition_error(format!(
            "expected {keyword}, found {token}"
        )))
    }
}

/// Case-insensitive keyword comparison.
fn keyword_is(token: &str, keyword: &str) -> bool {
    token.eq_ignore_ascii_case(keyword)
}

/// True for tokens that open one of the statement's clauses.
fn is_clause_keyword(token: &str) -> bool {
    CLAUSE_KEYWORDS
        .iter()
        .any(|keyword| keyword_is(token, keyword))
}

/// Build the typed error the scope DDL handler reports as SQLSTATE 42601.
fn condition_error(detail: impl Into<String>) -> crate::Error {
    crate::Error::BadRequest {
        detail: detail.into(),
    }
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
