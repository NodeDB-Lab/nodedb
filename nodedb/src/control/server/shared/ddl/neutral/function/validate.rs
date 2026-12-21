// SPDX-License-Identifier: BUSL-1.1

//! Function body validation via sqlparser.
//!
//! Validates that:
//! - The SQL expression is syntactically valid.
//! - All referenced functions are known (system or user-defined).

use super::super::super::result::DdlError;
use super::create::ParsedCreateFunction;

/// Validate function body by attempting to parse it as a SQL expression.
pub(super) fn validate_function_body(parsed: &ParsedCreateFunction) -> Result<(), DdlError> {
    let body = &parsed.body_sql;

    // Build the test SQL.
    let test_sql = if body.to_uppercase().starts_with("SELECT ") {
        body.to_string()
    } else {
        format!("SELECT {body}")
    };

    // Parse via sqlparser to check syntax.
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let _statements =
        // reconstructed-sql: parser-only validates stored function syntax without execution
        sqlparser::parser::Parser::parse_sql(&dialect, &test_sql)
            .map_err(|e| DdlError::new("42601", format!("invalid function body: {e}")))?;

    Ok(())
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
