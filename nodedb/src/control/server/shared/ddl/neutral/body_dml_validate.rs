// SPDX-License-Identifier: BUSL-1.1

//! Shared validation for inner DML statements inside procedural SQL bodies
//! (triggers, schedules).

use std::borrow::Cow;

use crate::control::planner::procedural::ast::{ProceduralBlock, Statement};

use super::super::result::DdlError;

/// Walk a parsed [`ProceduralBlock`] (body statements and exception handlers)
/// and syntax-validate each inner DML statement.
///
/// `label` prefixes syntax error messages (e.g. `"schedule"` or `"trigger"`).
/// `transform` optionally rewrites each candidate DML statement before
/// preprocessing and parsing (e.g. substituting `NEW.`/`OLD.` row refs).
pub(super) fn validate_block_dml<F>(
    block: &ProceduralBlock,
    label: &str,
    transform: F,
) -> Result<(), DdlError>
where
    F: Fn(&str) -> Cow<'_, str>,
{
    validate_statements(&block.statements, label, &transform)?;
    for handler in &block.exception_handlers {
        validate_statements(&handler.body, label, &transform)?;
    }
    Ok(())
}

fn validate_statements<F>(stmts: &[Statement], label: &str, transform: &F) -> Result<(), DdlError>
where
    F: Fn(&str) -> Cow<'_, str>,
{
    for stmt in stmts {
        match stmt {
            Statement::Sql { sql } => validate_dml_sql(sql, label, transform)?,
            Statement::If {
                then_block,
                elsif_branches,
                else_block,
                ..
            } => {
                validate_statements(then_block, label, transform)?;
                for branch in elsif_branches {
                    validate_statements(&branch.body, label, transform)?;
                }
                if let Some(body) = else_block {
                    validate_statements(body, label, transform)?;
                }
            }
            Statement::Loop { body }
            | Statement::While { body, .. }
            | Statement::For { body, .. } => validate_statements(body, label, transform)?,
            _ => {}
        }
    }
    Ok(())
}

fn validate_dml_sql<F>(sql: &str, label: &str, transform: &F) -> Result<(), DdlError>
where
    F: Fn(&str) -> Cow<'_, str>,
{
    let trimmed = sql.trim();
    if trimmed.is_empty() || crate::control::sql_dispatch::is_sql_extension(trimmed) {
        return Ok(());
    }
    let first = trimmed.split_whitespace().next().unwrap_or("");
    if !matches!(
        first.to_ascii_uppercase().as_str(),
        "INSERT" | "UPSERT" | "UPDATE" | "DELETE" | "SELECT"
    ) {
        return Ok(());
    }
    let effective = transform(trimmed);
    if nodedb_sql::parser::array_stmt::try_parse_array_statement(effective.as_ref())
        .map_err(|e| DdlError::new("42601", format!("{label} body SQL error: {e}")))?
        .is_some()
    {
        return Ok(());
    }
    let preprocessed = nodedb_sql::parser::preprocess::preprocess(effective.as_ref())
        .map_err(|e| DdlError::new("42601", format!("{label} body SQL error: {e}")))?;
    let sql_to_parse = preprocessed
        .as_ref()
        .map_or(effective.as_ref(), |p| p.sql.as_str());
    // reconstructed-sql: parser-only validates trigger/schedule body DML syntax at DDL time without executing it
    nodedb_sql::parser::statement::parse_sql(sql_to_parse)
        .map_err(|e| DdlError::new("42601", format!("{label} body SQL error: {e}")))?;
    Ok(())
}
