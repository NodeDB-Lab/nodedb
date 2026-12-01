// SPDX-License-Identifier: BUSL-1.1

//! Shared parsing helpers for function DDL statements.
//!
//! SQL type mapping, identifier validation, parameter parsing, and
//! utility functions used by both CREATE and DROP handlers.
//!
//! Parse errors are the protocol-neutral [`DdlError`]. `find_matching_paren`
//! is inlined here to keep this family self-contained.

use arrow::datatypes::DataType;
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use crate::control::security::catalog::FunctionParam;

use super::super::super::result::DdlError;

// ─── SQL type mapping ────────────────────────────────────────────────────────

/// Map SQL type name to Arrow DataType.
pub(super) fn sql_type_to_arrow(sql_type: &str) -> Option<DataType> {
    let normalized = sql_type.trim().to_uppercase();
    match normalized.as_str() {
        "TEXT" | "VARCHAR" | "STRING" => Some(DataType::Utf8),
        "INT" | "INT4" | "INTEGER" => Some(DataType::Int32),
        "INT2" | "SMALLINT" => Some(DataType::Int16),
        "INT8" | "BIGINT" => Some(DataType::Int64),
        "FLOAT" | "FLOAT4" | "REAL" => Some(DataType::Float32),
        "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" => Some(DataType::Float64),
        "BOOL" | "BOOLEAN" => Some(DataType::Boolean),
        "BYTEA" | "BINARY" => Some(DataType::Binary),
        "DECIMAL" | "NUMERIC" => Some(DataType::Decimal128(38, 10)),
        _ => parse_parameterized_decimal(&normalized),
    }
}

fn parse_parameterized_decimal(sql_type: &str) -> Option<DataType> {
    let rest = sql_type
        .strip_prefix("DECIMAL")
        .or_else(|| sql_type.strip_prefix("NUMERIC"))?
        .trim();
    let inner = rest.strip_prefix('(')?.strip_suffix(')')?.trim();
    let mut parts = inner.split(',').map(str::trim);
    let precision: u8 = parts.next()?.parse().ok()?;
    let scale: i8 = match parts.next() {
        Some(s) => s.parse().ok()?,
        None => 0,
    };
    if parts.next().is_some()
        || precision == 0
        || precision > 38
        || scale < 0
        || scale as u8 > precision
    {
        return None;
    }
    Some(DataType::Decimal128(precision, scale))
}

// ─── Identifier & parameter parsing ──────────────────────────────────────────

/// Validate that a name is a legal SQL identifier (alphanumeric + underscore).
pub(super) fn validate_identifier(name: &str) -> Result<(), DdlError> {
    if name.is_empty() {
        return Err(DdlError::new("42601", "identifier cannot be empty"));
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(DdlError::new(
            "42601",
            format!("invalid identifier: '{name}'"),
        ));
    }
    if name.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        return Err(DdlError::new(
            "42601",
            format!("identifier cannot start with digit: '{name}'"),
        ));
    }
    Ok(())
}

/// Parse comma-separated parameter list: `"email TEXT, threshold FLOAT"`.
pub(super) fn parse_parameters(params_str: &str) -> Result<Vec<FunctionParam>, DdlError> {
    let trimmed = params_str.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut params = Vec::new();
    for part in split_top_level_commas(trimmed) {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = part.split_whitespace().collect();
        if tokens.len() < 2 {
            return Err(DdlError::new(
                "42601",
                format!("parameter must have name and type: '{part}'"),
            ));
        }
        let param_name = tokens[0].to_lowercase();
        validate_identifier(&param_name)?;
        // Type may be multi-word (e.g., "DOUBLE PRECISION", "FLOAT[]").
        let param_type = tokens[1..].join(" ").to_uppercase();
        if sql_type_to_arrow(&param_type).is_none() {
            return Err(DdlError::new(
                "42601",
                format!("unsupported parameter type: '{param_type}'"),
            ));
        }
        params.push(FunctionParam {
            name: param_name,
            data_type: param_type,
        });
    }
    Ok(params)
}

fn find_whitespace_bounded_kw(haystack: &str, kw: &str) -> Option<usize> {
    let mut offset = 0usize;
    while let Some(rel) = find_ascii_case_insensitive(&haystack[offset..], kw) {
        let start = offset + rel;
        let end = start + kw.len();
        let before_ok = start > 0 && haystack.as_bytes()[start - 1].is_ascii_whitespace();
        let after_ok = haystack
            .as_bytes()
            .get(end)
            .is_none_or(|b| b.is_ascii_whitespace());
        if before_ok && after_ok {
            return Some(start);
        }
        offset = start + 1;
        while offset < haystack.len() && !haystack.is_char_boundary(offset) {
            offset += 1;
        }
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut start = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = (depth - 1).max(0),
            ',' if depth == 0 => {
                parts.push(&s[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

/// Find the matching closing paren for the open paren at `start`.
///
/// Returns the index of the closing `)`, or `None` if unmatched.
pub(super) fn find_matching_paren(s: &str, start: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    for (i, &b) in bytes.iter().enumerate().skip(start) {
        match b {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

// ─── Shared CREATE FUNCTION header parsing ──────────────────────────────────

/// Result of parsing `CREATE [OR REPLACE] FUNCTION name(params) RETURNS type`.
pub(super) struct FunctionHeader {
    pub or_replace: bool,
    pub name: String,
    pub parameters: Vec<FunctionParam>,
    pub return_type: String,
    /// The remainder of the SQL string after the return type.
    pub rest: String,
}

/// Parse the common header of a CREATE FUNCTION statement:
/// `CREATE [OR REPLACE] FUNCTION <name>(<params>) RETURNS <type>`
///
/// `terminators` are keywords (with leading space) that end the return type
/// (e.g. `[" AS ", " IMMUTABLE ", " LANGUAGE "]`).
///
/// Returns the parsed header and the remaining SQL after the return type,
/// which varies by language (volatility+AS for SQL, LANGUAGE WASM for WASM).
pub(super) fn parse_function_header(
    sql: &str,
    terminators: &[&str],
) -> Result<FunctionHeader, DdlError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();

    let (or_replace, after) = if trimmed
        .get(.."CREATE OR REPLACE FUNCTION ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE OR REPLACE FUNCTION "))
    {
        (
            true,
            trimmed
                .get("CREATE OR REPLACE FUNCTION ".len()..)
                .unwrap_or_default(),
        )
    } else if trimmed
        .get(.."CREATE FUNCTION ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CREATE FUNCTION "))
    {
        (
            false,
            trimmed.get("CREATE FUNCTION ".len()..).unwrap_or_default(),
        )
    } else {
        return Err(DdlError::new("42601", "expected CREATE FUNCTION"));
    };

    // Name
    let paren_open = after
        .find('(')
        .ok_or_else(|| DdlError::new("42601", "expected '(' after function name"))?;
    let name = after
        .get(..paren_open)
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    if name.is_empty() {
        return Err(DdlError::new("42601", "function name is required"));
    }
    validate_identifier(&name)?;

    // Parameters
    let paren_close = find_matching_paren(after, paren_open)
        .ok_or_else(|| DdlError::new("42601", "unmatched '(' in parameter list"))?;
    let params_str = after.get(paren_open + 1..paren_close).unwrap_or_default();
    let parameters = parse_parameters(params_str)?;

    // RETURNS <type>
    let after_params = after.get(paren_close + 1..).unwrap_or_default().trim();
    if !after_params
        .get(.."RETURNS ".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("RETURNS "))
    {
        return Err(DdlError::new("42601", "expected RETURNS <type>"));
    }
    let after_returns = after_params
        .get("RETURNS ".len()..)
        .unwrap_or_default()
        .trim();

    // Find the earliest terminator keyword to delimit the return type, allowing
    // any ASCII whitespace (space, tab, newline) around the keyword.
    let mut earliest = after_returns.len();
    for term in terminators {
        let kw = term.trim();
        if let Some(pos) = find_whitespace_bounded_kw(after_returns, kw) {
            earliest = earliest.min(pos);
        }
    }

    let return_type = after_returns
        .get(..earliest)
        .unwrap_or_default()
        .trim()
        .to_uppercase();
    let rest = after_returns
        .get(earliest..)
        .unwrap_or_default()
        .trim()
        .to_string();

    if return_type.is_empty() {
        return Err(DdlError::new("42601", "return type is required"));
    }

    Ok(FunctionHeader {
        or_replace,
        name,
        parameters,
        return_type,
        rest,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_type_mapping() {
        assert_eq!(sql_type_to_arrow("TEXT"), Some(DataType::Utf8));
        assert_eq!(sql_type_to_arrow("INT"), Some(DataType::Int32));
        assert_eq!(sql_type_to_arrow("BIGINT"), Some(DataType::Int64));
        assert_eq!(sql_type_to_arrow("FLOAT"), Some(DataType::Float32));
        assert_eq!(sql_type_to_arrow("DOUBLE"), Some(DataType::Float64));
        assert_eq!(sql_type_to_arrow("BOOLEAN"), Some(DataType::Boolean));
        assert_eq!(
            sql_type_to_arrow("DECIMAL"),
            Some(DataType::Decimal128(38, 10))
        );
        assert_eq!(
            sql_type_to_arrow("NUMERIC(10, 2)"),
            Some(DataType::Decimal128(10, 2))
        );
        assert_eq!(sql_type_to_arrow("NONSENSE"), None);
    }

    #[test]
    fn valid_identifiers() {
        assert!(validate_identifier("foo").is_ok());
        assert!(validate_identifier("foo_bar").is_ok());
        assert!(validate_identifier("x1").is_ok());
    }

    #[test]
    fn invalid_identifiers() {
        assert!(validate_identifier("").is_err());
        assert!(validate_identifier("1bad").is_err());
        assert!(validate_identifier("a-b").is_err());
    }

    #[test]
    fn parse_params() {
        let params = parse_parameters("email TEXT, score FLOAT").unwrap();
        assert_eq!(params.len(), 2);
        assert_eq!(params[0].name, "email");
        assert_eq!(params[0].data_type, "TEXT");
        assert_eq!(params[1].name, "score");
        assert_eq!(params[1].data_type, "FLOAT");
    }

    #[test]
    fn parse_empty_params() {
        assert!(parse_parameters("").unwrap().is_empty());
        assert!(parse_parameters("  ").unwrap().is_empty());
    }

    #[test]
    fn matching_parens() {
        assert_eq!(find_matching_paren("(a, b)", 0), Some(5));
        assert_eq!(find_matching_paren("((a))", 0), Some(4));
        assert_eq!(find_matching_paren("(", 0), None);
    }
}
