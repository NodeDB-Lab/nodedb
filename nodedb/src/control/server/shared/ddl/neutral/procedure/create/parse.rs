// SPDX-License-Identifier: BUSL-1.1

//! `CREATE [OR REPLACE] PROCEDURE` surface-grammar parser.
//!
//! Hand-rolled instead of routing through `nodedb-sql` because the
//! procedure body is a procedural-SQL block (BEGIN ... END) that the
//! main SQL parser doesn't yet tokenise as a single statement; the
//! parser here lifts the body verbatim and lets the procedural-SQL
//! parser handle it downstream.
//!
//! Parse errors are the protocol-neutral [`DdlError`].

use nodedb_types::error::sqlstate;
use nodedb_types::kv_parsing::{IntervalParseError, parse_interval_to_ms};

use crate::control::security::catalog::procedure_types::{ParamDirection, ProcedureParam};
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;

use super::super::super::super::result::DdlError;
use super::super::parens::find_matching_paren;

/// Output of [`parse_create_procedure`] — every field needed to
/// assemble a `StoredProcedure`.
#[derive(Debug)]
pub struct ParsedCreateProcedure {
    pub or_replace: bool,
    pub name: String,
    pub parameters: Vec<ProcedureParam>,
    pub body_sql: String,
    pub max_iterations: u64,
    pub timeout_secs: u64,
}

/// Parse `CREATE [OR REPLACE] PROCEDURE <name>(<params>)
/// [WITH (...)] AS BEGIN ... END;`.
pub fn parse_create_procedure(sql: &str) -> Result<ParsedCreateProcedure, DdlError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();

    let (or_replace, rest) = if trimmed
        .get(.."CREATE OR REPLACE PROCEDURE ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE OR REPLACE PROCEDURE "))
    {
        (
            true,
            trimmed
                .get("CREATE OR REPLACE PROCEDURE ".len()..)
                .unwrap_or_default(),
        )
    } else if trimmed
        .get(.."CREATE PROCEDURE ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE PROCEDURE "))
    {
        (
            false,
            trimmed.get("CREATE PROCEDURE ".len()..).unwrap_or_default(),
        )
    } else {
        return Err(DdlError::new("42601", "expected CREATE PROCEDURE"));
    };

    // Find param list in parens.
    let paren_open = rest
        .find('(')
        .ok_or_else(|| DdlError::new("42601", "expected '(' after procedure name"))?;
    let name = parse_ident_token(rest.get(..paren_open).unwrap_or_default().trim())?;

    let paren_close = find_matching_paren(rest, paren_open)
        .ok_or_else(|| DdlError::new("42601", "unmatched '(' in parameter list"))?;
    let params_str = rest.get(paren_open + 1..paren_close).unwrap_or_default();
    let parameters = parse_procedure_params(params_str)?;

    let after_params = rest.get(paren_close + 1..).unwrap_or_default().trim();

    // Optional WITH (...) clause.
    let (max_iterations, timeout_secs, after_with) = parse_with_clause(after_params)?;

    // Expect AS then BEGIN...END body.
    let has_as = after_with
        .get(.."AS".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AS"));
    let has_as_separator = after_with
        .as_bytes()
        .get("AS".len())
        .is_some_and(|byte| byte.is_ascii_whitespace());
    let body_start = if has_as && has_as_separator {
        after_with.get("AS".len()..).unwrap_or_default().trim()
    } else {
        after_with
    };

    let body_sql = body_start.trim().trim_end_matches(';').trim().to_string();
    if body_sql.is_empty()
        || !body_sql
            .get(.."BEGIN".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("BEGIN"))
    {
        return Err(DdlError::new(
            "42601",
            "procedure body must start with BEGIN",
        ));
    }

    Ok(ParsedCreateProcedure {
        or_replace,
        name,
        parameters,
        body_sql,
        max_iterations,
        timeout_secs,
    })
}

/// Parse a comma-separated parameter list with optional `IN`/`OUT`/`INOUT`
/// direction prefixes.
fn parse_procedure_params(params_str: &str) -> Result<Vec<ProcedureParam>, DdlError> {
    let trimmed = params_str.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut params = Vec::new();
    for part in trimmed.split(',') {
        let tokens: Vec<&str> = part.split_whitespace().collect();
        if tokens.is_empty() {
            continue;
        }

        // Optional direction: IN/OUT/INOUT.
        let (direction, name_idx) = match tokens[0].to_uppercase().as_str() {
            "IN" if tokens.len() >= 3 => (ParamDirection::In, 1),
            "OUT" if tokens.len() >= 3 => (ParamDirection::Out, 1),
            "INOUT" if tokens.len() >= 3 => (ParamDirection::InOut, 1),
            _ => (ParamDirection::In, 0), // default IN
        };

        if name_idx + 1 >= tokens.len() {
            return Err(DdlError::new(
                "42601",
                format!("parameter must have name and type: '{}'", part.trim()),
            ));
        }

        let name = parse_ident_token(tokens[name_idx])?;
        let data_type = tokens[name_idx + 1..].join(" ").to_uppercase();

        params.push(ProcedureParam {
            name,
            data_type,
            direction,
        });
    }
    Ok(params)
}

/// Loop iterations a procedure runs when `WITH` names no `MAX_ITERATIONS`.
const DEFAULT_MAX_ITERATIONS: u64 = 1_000_000;

/// Seconds a procedure runs when `WITH` names no `TIMEOUT`.
const DEFAULT_TIMEOUT_SECS: u64 = 60;

/// Parse the optional `WITH (MAX_ITERATIONS = N, TIMEOUT = <duration>)`
/// clause. Returns `(max_iterations, timeout_secs, rest)` where `rest` is the
/// unconsumed tail of the input. Any other option, an option with no `=`, and
/// an option given twice are refused.
fn parse_with_clause(s: &str) -> Result<(u64, u64, &str), DdlError> {
    let defaults = (DEFAULT_MAX_ITERATIONS, DEFAULT_TIMEOUT_SECS, s);
    if !s
        .get(.."WITH".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("WITH"))
    {
        return Ok(defaults);
    }

    let after_with = s.get("WITH".len()..).unwrap_or_default().trim_start();
    if !after_with.starts_with('(') {
        return Ok(defaults);
    }

    let close = after_with
        .find(')')
        .ok_or_else(|| DdlError::new(sqlstate::SYNTAX_ERROR, "unmatched '(' in WITH clause"))?;
    let inner = after_with.get(1..close).unwrap_or_default();
    let rest = after_with.get(close + 1..).unwrap_or_default().trim();

    let mut max_iterations = None;
    let mut timeout_secs = None;
    for part in inner.split(',').map(str::trim) {
        if part.is_empty() {
            continue;
        }
        let Some((key, value)) = part.split_once('=') else {
            return Err(DdlError::new(
                sqlstate::SYNTAX_ERROR,
                format!("WITH option '{part}' has no value: write <option> = <value>"),
            ));
        };
        let (key, value) = (key.trim().to_ascii_uppercase(), value.trim());
        let repeated = match key.as_str() {
            "MAX_ITERATIONS" => max_iterations
                .replace(parse_max_iterations(value)?)
                .is_some(),
            "TIMEOUT" => timeout_secs.replace(parse_timeout_secs(value)?).is_some(),
            _ => {
                return Err(DdlError::new(
                    sqlstate::SYNTAX_ERROR,
                    format!("unknown WITH option '{key}': expected TIMEOUT or MAX_ITERATIONS"),
                ));
            }
        };
        if repeated {
            return Err(DdlError::new(
                sqlstate::SYNTAX_ERROR,
                format!("WITH option {key} given twice: keep one"),
            ));
        }
    }

    Ok((
        max_iterations.unwrap_or(DEFAULT_MAX_ITERATIONS),
        timeout_secs.unwrap_or(DEFAULT_TIMEOUT_SECS),
        rest,
    ))
}

fn parse_max_iterations(raw: &str) -> Result<u64, DdlError> {
    raw.parse().map_err(|_| {
        DdlError::new(
            sqlstate::SYNTAX_ERROR,
            format!("invalid MAX_ITERATIONS value {raw}: expected a whole number"),
        )
    })
}

/// A `TIMEOUT` value in whole seconds. A number without a unit counts
/// seconds, quoted or bare. A duration (`'5s'`, `'2 minutes'`) reads as every
/// other DDL interval does. Zero is refused: no CALL finishes in it.
fn parse_timeout_secs(raw: &str) -> Result<u64, DdlError> {
    let out_of_range = || {
        DdlError::new(
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            format!("TIMEOUT value {raw} out of range: use a shorter time"),
        )
    };
    let invalid = |reason: &str| {
        DdlError::new(
            sqlstate::SYNTAX_ERROR,
            format!(
                "invalid TIMEOUT value {raw}: {reason}; write seconds (30) or a duration ('5s')"
            ),
        )
    };

    let number = raw.trim_matches('\'').trim();
    let secs = if !number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()) {
        number.parse::<u64>().map_err(|_| out_of_range())?
    } else {
        let ms = parse_interval_to_ms(raw).map_err(|error| match error {
            IntervalParseError::Overflow(_) => out_of_range(),
            other => invalid(&other.to_string()),
        })?;
        if !ms.is_multiple_of(1_000) {
            return Err(invalid("it is not a whole number of seconds"));
        }
        ms / 1_000
    };

    if secs == 0 {
        return Err(invalid("it must be at least one second"));
    }
    std::time::Instant::now()
        .checked_add(std::time::Duration::from_secs(secs))
        .map(|_| secs)
        .ok_or_else(out_of_range)
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
