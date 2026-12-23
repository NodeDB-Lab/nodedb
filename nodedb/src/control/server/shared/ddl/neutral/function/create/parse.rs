// SPDX-License-Identifier: BUSL-1.1

//! Parse a `CREATE [OR REPLACE] FUNCTION` statement into a
//! typed `ParsedCreateFunction`.

use crate::control::security::catalog::{FunctionParam, FunctionVolatility};
use crate::control::server::shared::ddl::result::DdlError;

use super::super::parse::parse_function_header;

/// Parsed components of a `CREATE FUNCTION` statement.
pub struct ParsedCreateFunction {
    pub or_replace: bool,
    pub name: String,
    pub parameters: Vec<FunctionParam>,
    pub return_type: String,
    pub volatility: FunctionVolatility,
    pub body_sql: String,
}

/// Parse a CREATE [OR REPLACE] FUNCTION statement.
///
/// Grammar:
/// ```text
/// CREATE [OR REPLACE] FUNCTION <name>(<param_name> <type> [, ...])
///   RETURNS <type>
///   [IMMUTABLE | STABLE | VOLATILE]
///   AS <sql_expression> ;
/// ```
pub fn parse_create_function(sql: &str) -> Result<ParsedCreateFunction, DdlError> {
    // Use shared header parser — SQL functions terminate return type at
    // AS / volatility / LANGUAGE / BEGIN.
    let header = parse_function_header(
        sql,
        &["AS", "IMMUTABLE", "STABLE", "VOLATILE", "LANGUAGE", "BEGIN"],
    )?;

    let (volatility, body_part) = extract_volatility_and_body(&header.rest)?;

    let trimmed = body_part.trim().trim_end_matches(';').trim();
    let unwrapped = strip_dollar_quotes(trimmed).trim();
    let body_sql = unwrapped.to_string();
    if body_sql.is_empty() {
        return Err(DdlError::new("42601", "function body is empty"));
    }

    Ok(ParsedCreateFunction {
        or_replace: header.or_replace,
        name: header.name,
        parameters: header.parameters,
        return_type: header.return_type,
        volatility,
        body_sql,
    })
}

/// Extract optional volatility / `LANGUAGE SQL` modifiers and the body after
/// `AS` (or directly starting with `BEGIN <ws>`).
fn extract_volatility_and_body(s: &str) -> Result<(FunctionVolatility, &str), DdlError> {
    let mut rest = s.trim();
    let mut volatility = FunctionVolatility::Immutable; // default

    loop {
        let mut matched = false;
        for kw in ["IMMUTABLE", "STABLE", "VOLATILE"] {
            if rest
                .get(..kw.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(kw))
                && rest
                    .as_bytes()
                    .get(kw.len())
                    .is_some_and(|b| b.is_ascii_whitespace())
            {
                volatility = FunctionVolatility::parse(kw).unwrap_or_default();
                rest = rest.get(kw.len()..).unwrap_or_default().trim();
                matched = true;
                break;
            }
        }
        if !matched
            && rest
                .get(.."LANGUAGE".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("LANGUAGE"))
            && rest
                .as_bytes()
                .get("LANGUAGE".len())
                .is_some_and(|b| b.is_ascii_whitespace())
        {
            let after_lang = rest.get("LANGUAGE".len()..).unwrap_or_default().trim();
            if after_lang
                .get(.."SQL".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SQL"))
                && after_lang
                    .as_bytes()
                    .get("SQL".len())
                    .is_some_and(|b| b.is_ascii_whitespace())
            {
                rest = after_lang.get("SQL".len()..).unwrap_or_default().trim();
                matched = true;
            }
        }
        if !matched {
            break;
        }
    }

    let has_as = rest
        .get(.."AS".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AS"));
    let has_as_separator = rest
        .as_bytes()
        .get("AS".len())
        .is_some_and(|byte| byte.is_ascii_whitespace());
    if has_as && has_as_separator {
        let body = rest.get("AS".len()..).unwrap_or_default().trim();
        return Ok((volatility, body));
    }
    if has_as {
        return Err(DdlError::new("42601", "expected function body after AS"));
    }

    // Allow omitting `AS` before a `BEGIN ... END` procedural block.
    let has_begin = rest
        .get(.."BEGIN".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("BEGIN"))
        && rest
            .as_bytes()
            .get("BEGIN".len())
            .is_some_and(|byte| byte.is_ascii_whitespace());
    if has_begin {
        return Ok((volatility, rest));
    }

    Err(DdlError::new("42601", "expected AS <body>"))
}

/// Strip matching outer PostgreSQL dollar quotes (`$$...$$` or `$tag$...$tag$`).
fn strip_dollar_quotes(s: &str) -> &str {
    let bytes = s.as_bytes();
    if bytes.first() != Some(&b'$') {
        return s;
    }
    let Some(end_rel) = bytes.iter().skip(1).position(|&b| b == b'$') else {
        return s;
    };
    let tag_end = end_rel + 2;
    let tag = &s[..tag_end];
    let inner_ok = tag[1..tag.len() - 1]
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !inner_ok || s.len() < tag.len() * 2 {
        return s;
    }
    if let Some(after_open) = s.strip_prefix(tag)
        && let Some(inner) = after_open.strip_suffix(tag)
    {
        return inner;
    }
    s
}

#[cfg(test)]
#[path = "parse_tests.rs"]
mod tests;
