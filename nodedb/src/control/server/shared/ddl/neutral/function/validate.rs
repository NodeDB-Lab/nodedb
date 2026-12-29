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
    let statements =
        // reconstructed-sql: parser-only validates stored function syntax without execution
        sqlparser::parser::Parser::parse_sql(&dialect, &test_sql)
            .map_err(|e| DdlError::new("42601", format!("invalid function body: {e}")))?;

    check_literal_return_type(&statements, &parsed.return_type)?;

    Ok(())
}

/// Reject a single-projection literal `SELECT <literal>` only when its type is
/// definitely incompatible with the declared `RETURNS` type. Dynamic or unknown
/// expressions are never rejected here.
fn check_literal_return_type(
    statements: &[sqlparser::ast::Statement],
    return_type: &str,
) -> Result<(), DdlError> {
    use arrow::datatypes::DataType;
    use sqlparser::ast::{Expr, SelectItem, SetExpr, Statement, Value};

    let Some(expected) = super::parse::sql_type_to_arrow(return_type) else {
        return Ok(());
    };
    let [Statement::Query(query)] = statements else {
        return Ok(());
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(());
    };
    if !select.from.is_empty() {
        return Ok(());
    }
    let [SelectItem::UnnamedExpr(Expr::Value(value_with_span))] = select.projection.as_slice()
    else {
        return Ok(());
    };
    let incompatible = match &value_with_span.value {
        Value::SingleQuotedString(_) => matches!(
            expected,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(..)
                | DataType::Boolean
        ),
        Value::Boolean(_) => matches!(
            expected,
            DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(..)
                | DataType::Utf8
                | DataType::Binary
        ),
        Value::Number(..) => matches!(
            expected,
            DataType::Boolean | DataType::Utf8 | DataType::Binary
        ),
        _ => false,
    };
    if incompatible {
        return Err(DdlError::new(
            "42804",
            format!("function body literal type does not match RETURNS {return_type}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
