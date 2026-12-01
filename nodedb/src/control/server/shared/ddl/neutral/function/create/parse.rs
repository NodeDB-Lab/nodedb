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
    // Use shared header parser — SQL functions terminate return type at LANGUAGE/volatility/AS/BEGIN.
    let header = parse_function_header(
        sql,
        &[
            " AS ",
            " LANGUAGE ",
            " IMMUTABLE ",
            " STABLE ",
            " VOLATILE ",
            " BEGIN ",
            " BEGIN\n",
            "\nBEGIN ",
            "\nBEGIN\n",
        ],
    )?;

    let (volatility, body_part) = extract_volatility_and_body(&header.rest)?;

    let mut body_sql = body_part.trim().trim_end_matches(';').trim().to_string();
    if body_sql.starts_with("$$") {
        let stripped = body_sql
            .strip_prefix("$$")
            .and_then(|s| s.strip_suffix("$$"))
            .ok_or_else(|| DdlError::new("42601", "unclosed $$ function body"))?;
        body_sql = stripped.trim().trim_end_matches(';').trim().to_string();
    }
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

/// Extract optional LANGUAGE SQL and volatility keywords and the body after AS (or BEGIN).
fn extract_volatility_and_body(s: &str) -> Result<(FunctionVolatility, &str), DdlError> {
    let mut rest = s.trim();
    let mut volatility = FunctionVolatility::Immutable; // default

    loop {
        if let Some(after_lang) = strip_prefix_word_ci(rest, "LANGUAGE") {
            let after_lang = after_lang.trim_start();
            let lang_end = after_lang
                .find(|c: char| c.is_ascii_whitespace())
                .unwrap_or(after_lang.len());
            let lang = &after_lang[..lang_end];
            if !lang.eq_ignore_ascii_case("SQL") {
                return Err(DdlError::new(
                    "42601",
                    format!("unsupported function language: '{lang}'"),
                ));
            }
            rest = after_lang[lang_end..].trim();
            continue;
        }
        let mut matched_vol = false;
        for kw in ["IMMUTABLE", "STABLE", "VOLATILE"] {
            if let Some(after_vol) = strip_prefix_word_ci(rest, kw) {
                volatility = FunctionVolatility::parse(kw).unwrap_or_default();
                rest = after_vol.trim();
                matched_vol = true;
                break;
            }
        }
        if !matched_vol {
            break;
        }
    }

    if let Some(after_as) = strip_prefix_word_ci(rest, "AS") {
        let body = after_as.trim();
        if body.is_empty() {
            return Err(DdlError::new("42601", "expected function body after AS"));
        }
        return Ok((volatility, body));
    }
    if strip_prefix_word_ci(rest, "BEGIN").is_some() {
        return Ok((volatility, rest));
    }
    if rest
        .get(.."AS".len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("AS"))
    {
        return Err(DdlError::new("42601", "expected function body after AS"));
    }
    Err(DdlError::new("42601", "expected AS <body>"))
}

fn strip_prefix_word_ci<'a>(s: &'a str, word: &str) -> Option<&'a str> {
    let prefix = s.get(..word.len())?;
    if !prefix.eq_ignore_ascii_case(word) {
        return None;
    }
    let next = s.as_bytes().get(word.len());
    if next.is_none_or(|b| b.is_ascii_whitespace()) {
        s.get(word.len()..)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_simple_expression_function() {
        let sql =
            "CREATE FUNCTION normalize_email(email TEXT) RETURNS TEXT AS SELECT LOWER(TRIM(email))";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.name, "normalize_email");
        assert!(!parsed.or_replace);
        assert_eq!(parsed.parameters.len(), 1);
        assert_eq!(parsed.parameters[0].name, "email");
        assert_eq!(parsed.parameters[0].data_type, "TEXT");
        assert_eq!(parsed.return_type, "TEXT");
        assert_eq!(parsed.body_sql, "SELECT LOWER(TRIM(email))");
        assert_eq!(parsed.volatility, FunctionVolatility::Immutable);
    }

    #[test]
    fn parse_or_replace() {
        let sql = "CREATE OR REPLACE FUNCTION f(x INT) RETURNS INT AS SELECT x + 1";
        let parsed = parse_create_function(sql).unwrap();
        assert!(parsed.or_replace);
        assert_eq!(parsed.name, "f");
    }

    #[test]
    fn parse_multi_param() {
        let sql = "CREATE FUNCTION add(a FLOAT, b FLOAT) RETURNS FLOAT AS SELECT a + b";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.parameters.len(), 2);
        assert_eq!(parsed.parameters[0].name, "a");
        assert_eq!(parsed.parameters[1].name, "b");
        assert_eq!(parsed.return_type, "FLOAT");
    }

    #[test]
    fn parse_no_params() {
        let sql = "CREATE FUNCTION pi() RETURNS FLOAT AS SELECT 3.14159";
        let parsed = parse_create_function(sql).unwrap();
        assert!(parsed.parameters.is_empty());
        assert_eq!(parsed.body_sql, "SELECT 3.14159");
    }

    #[test]
    fn parse_explicit_volatility() {
        let sql = "CREATE FUNCTION f(x INT) RETURNS INT VOLATILE AS SELECT x";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.volatility, FunctionVolatility::Volatile);
    }

    #[test]
    fn parse_stable_volatility() {
        let sql = "CREATE FUNCTION f(x INT) RETURNS INT STABLE AS SELECT x";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.volatility, FunctionVolatility::Stable);
    }

    #[test]
    fn parse_with_semicolon() {
        let sql = "CREATE FUNCTION f(x INT) RETURNS INT AS SELECT x + 1;";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.body_sql, "SELECT x + 1");
    }

    #[test]
    fn parse_error_no_returns() {
        let sql = "CREATE FUNCTION f(x INT) AS SELECT x";
        assert!(parse_create_function(sql).is_err());
    }

    #[test]
    fn parse_error_bad_type() {
        let sql = "CREATE FUNCTION f(x FOOBAR) RETURNS INT AS SELECT x";
        assert!(parse_create_function(sql).is_err());
    }

    #[test]
    fn parse_error_empty_body() {
        let sql = "CREATE FUNCTION f(x INT) RETURNS INT AS";
        assert!(parse_create_function(sql).is_err());
    }

    #[test]
    fn parse_procedural_body() {
        let sql = "CREATE FUNCTION classify(score INT) RETURNS TEXT AS \
                    BEGIN \
                      IF score > 90 THEN RETURN 'excellent'; \
                      ELSIF score > 70 THEN RETURN 'good'; \
                      ELSE RETURN 'needs improvement'; \
                      END IF; \
                    END";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.name, "classify");
        assert!(parsed.body_sql.starts_with("BEGIN"));

        use crate::control::planner::procedural::ast::BodyKind;
        assert!(matches!(
            BodyKind::detect(&parsed.body_sql),
            BodyKind::Procedural
        ));
        let block = crate::control::planner::procedural::parse_block(&parsed.body_sql);
        assert!(block.is_ok(), "procedural parse failed: {:?}", block.err());
    }

    #[test]
    fn parse_dml_in_procedural_body() {
        let sql = "CREATE FUNCTION bad_func(x INT) RETURNS INT AS \
                    BEGIN INSERT INTO t (id) VALUES (x); RETURN x; END";
        let parsed = parse_create_function(sql).unwrap();

        use crate::control::planner::procedural::ast::BodyKind;
        assert!(matches!(
            BodyKind::detect(&parsed.body_sql),
            BodyKind::Procedural
        ));
        let block = crate::control::planner::procedural::parse_block(&parsed.body_sql).unwrap();

        let result = crate::control::planner::procedural::validate_function_block(&block);
        assert!(result.is_err(), "should reject DML: {:?}", result);
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("side-effecting"),
            "error should reject side-effecting SQL, got: {err_msg}"
        );
    }

    #[test]
    fn parse_decimal_param_and_language_sql_procedural_without_as() {
        let sql = "CREATE OR REPLACE FUNCTION tier_label(amount DECIMAL) \
                   RETURNS VARCHAR LANGUAGE SQL STABLE \
                   BEGIN \
                     IF amount > 1000 THEN RETURN 'premium'; \
                     ELSIF amount > 100 THEN RETURN 'standard'; \
                     ELSE RETURN 'basic'; \
                     END IF; \
                   END";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.name, "tier_label");
        assert_eq!(parsed.parameters[0].data_type, "DECIMAL");
        assert_eq!(parsed.return_type, "VARCHAR");
        assert_eq!(parsed.volatility, FunctionVolatility::Stable);
        assert!(parsed.body_sql.starts_with("BEGIN"));
    }

    #[test]
    fn parse_dollar_quoted_expression_with_language_sql() {
        let sql = "CREATE OR REPLACE FUNCTION full_name(first VARCHAR, last VARCHAR) \
                   RETURNS VARCHAR LANGUAGE SQL IMMUTABLE \
                   AS $$ first || ' ' || last $$";
        let parsed = parse_create_function(sql).unwrap();
        assert_eq!(parsed.name, "full_name");
        assert_eq!(parsed.volatility, FunctionVolatility::Immutable);
        assert_eq!(parsed.body_sql, "first || ' ' || last");
    }
}
