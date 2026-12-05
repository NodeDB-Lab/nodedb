// SPDX-License-Identifier: Apache-2.0

// Library code propagates errors; tests may unwrap.
#![cfg_attr(not(test), deny(clippy::unwrap_used))]

//! nodedb-sql: SQL parser, planner, and optimizer for NodeDB.
//!
//! Parses SQL via sqlparser-rs, resolves against a catalog, and produces
//! `SqlPlan` — an intermediate representation that both Origin (server)
//! and Lite (embedded) map to their own execution model.
//!
//! ```text
//! SQL → parse → resolve → plan → optimize → SqlPlan
//! ```

pub mod aggregate_walk;
pub mod catalog;
pub mod coerce;
pub mod ddl_ast;
pub mod dsl_bind;
pub mod engine_rules;
pub mod error;
pub mod fts_types;
pub mod functions;
pub mod optimizer;
pub mod params;
pub mod params_composite;
mod params_int_width;
pub mod params_typed;
pub mod params_value;
pub mod parser;
pub mod placeholder_types;
pub mod planner;
pub mod query_expr;
pub mod reserved;
pub mod resolver;
pub mod temporal;
pub mod txn_control;
pub mod types;
pub mod types_array;
pub mod types_expr;
pub mod valid_time;
pub mod visitor;

pub use temporal::{TemporalScope, ValidTime};
pub use visitor::PlanVisitor;
pub use visitor::dispatch;
pub use visitor::plan_visitor::args::*;

pub use catalog::{SqlCatalog, SqlCatalogError};
pub use error::{Result, SqlError};
pub use params::ParamValue;
pub use parser::streaming_mv::{
    StreamingMvAggKind, StreamingMvAggSpec, StreamingMvQuerySpec, is_count_literal,
    parse_streaming_mv_query,
};
pub use parser::streaming_mv_filter::compile_streaming_mv_filter;
pub use placeholder_types::{InferredParamType, infer_placeholder_types};
pub use planner::returning::resolve_returning_items;
pub use txn_control::{TxnControl, TxnModes, classify};
pub use types::*;

/// Parse a standalone SQL expression string into an `SqlExpr`.
///
/// Used by the DEFAULT expression evaluator to handle arbitrary expressions
/// (e.g. `upper('x')`, `1 + 2`) that don't match the hard-coded keyword list.
pub fn parse_expr_string(expr_text: &str) -> Result<SqlExpr> {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let dialect = GenericDialect {};
    let mut parser =
        Parser::new(&dialect)
            .try_with_sql(expr_text)
            .map_err(|e| SqlError::Parse {
                detail: e.to_string(),
            })?;
    let ast_expr = parser.parse_expr().map_err(|e| SqlError::Parse {
        detail: e.to_string(),
    })?;
    let trailing = parser.peek_token();
    if trailing.token != sqlparser::tokenizer::Token::EOF {
        return Err(SqlError::Parse {
            detail: format!(
                "expression '{expr_text}' has trailing token '{}'. Remove trailing tokens",
                trailing.token
            ),
        });
    }

    resolver::expr::convert_expr(&ast_expr, &resolver::ColumnScope::Unchecked)
}

use functions::registry::FunctionRegistry;
use parser::array_stmt::{ArrayStatement, try_parse_array_statement};
use parser::preprocess;
use parser::statement::{StatementKind, classify as classify_statement, parse_sql};

/// Plan one or more SQL statements against the given catalog.
///
/// Handles NodeDB-specific syntax (UPSERT, `{ }` object literals) via
/// pre-processing before handing to sqlparser.
pub fn plan_sql(sql: &str, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    // Array DDL/DML uses non-standard syntax that sqlparser-rs cannot
    // accept. Intercept it before the standard preprocess pipeline.
    if let Some(stmt) = try_parse_array_statement(sql)? {
        return plan_array_statement(stmt, catalog);
    }
    // Refused before the parser: such a text does not parse, and the caller
    // must learn it is unsupported rather than read a syntax error.
    if let Some(statements) = preprocess::rewritten_batch(sql)? {
        refuse_rewritten_batch(true, statements)?;
    }
    let preprocessed = preprocess::preprocess(sql)?;
    let effective_sql = preprocessed.as_ref().map_or(sql, |p| p.sql.as_str());
    let is_upsert = preprocessed.as_ref().is_some_and(|p| p.is_upsert);
    let temporal = preprocessed
        .as_ref()
        .map(|p| p.temporal)
        .unwrap_or_default();

    let statements = parse_sql(effective_sql)?;
    refuse_rewritten_batch(preprocessed.is_some(), statements.len())?;
    plan_statements(&statements, is_upsert, temporal, catalog)
}

/// Plan SQL with bound parameters (prepared statement execution).
///
/// Parses the SQL (which may contain `$1`, `$2`, ... placeholders), substitutes
/// placeholder AST nodes with concrete literal values from `params`, then plans
/// normally. This avoids SQL text substitution entirely — parameters are bound
/// at the AST level, not the string level.
pub fn plan_sql_with_params(
    sql: &str,
    params: &[ParamValue],
    catalog: &dyn SqlCatalog,
) -> Result<Vec<SqlPlan>> {
    // Array DDL/DML never carries `$N` placeholders, but be defensive:
    // intercept the same way as the no-params path so the array surface
    // is reachable even if a client uses extended-query mode.
    if let Some(stmt) = try_parse_array_statement(sql)? {
        let _ = params; // arrays don't accept bound params today
        return plan_array_statement(stmt, catalog);
    }
    // Refused before the parser, exactly as the no-params path does.
    if let Some(statements) = preprocess::rewritten_batch(sql)? {
        refuse_rewritten_batch(true, statements)?;
    }
    let preprocessed = preprocess::preprocess(sql)?;
    let effective_sql = preprocessed.as_ref().map_or(sql, |p| p.sql.as_str());
    let is_upsert = preprocessed.as_ref().is_some_and(|p| p.is_upsert);
    let temporal = preprocessed
        .as_ref()
        .map(|p| p.temporal)
        .unwrap_or_default();

    let mut statements = parse_sql(effective_sql)?;
    refuse_rewritten_batch(preprocessed.is_some(), statements.len())?;
    for stmt in &mut statements {
        params::bind_params(stmt, params);
    }
    plan_statements(&statements, is_upsert, temporal, catalog)
}

/// Refuse a text of several statements that the preprocess rewrote.
///
/// The rewrite flags (`is_upsert`, `temporal`) describe one statement but
/// apply to every statement of the text. A caller plans each statement of a
/// request alone, so a rewritten batch here is a caller error.
fn refuse_rewritten_batch(rewritten: bool, statements: usize) -> Result<()> {
    if rewritten && statements > 1 {
        return Err(SqlError::Unsupported {
            detail: format!(
                "a text of {statements} statements holds an UPSERT, an object literal or a \
                 temporal clause. Plan each statement alone"
            ),
        });
    }
    Ok(())
}

/// Plan a list of parsed statements.
fn plan_statements(
    statements: &[sqlparser::ast::Statement],
    is_upsert: bool,
    temporal: TemporalScope,
    catalog: &dyn SqlCatalog,
) -> Result<Vec<SqlPlan>> {
    let functions = FunctionRegistry::new();
    let mut plans = Vec::new();

    for stmt in statements {
        match classify_statement(stmt) {
            StatementKind::Select(query) => {
                let plan =
                    planner::select::plan_statement_query(query, catalog, &functions, temporal)?;
                let plan = optimizer::optimize(plan, catalog)?;
                plans.push(plan);
            }
            StatementKind::Insert(ins) => {
                let mut dml_plans = if is_upsert {
                    valid_time::refuse_temporal_clause("UPSERT", &ins.table.to_string(), temporal)?;
                    planner::dml::plan_upsert(ins, catalog)?
                } else {
                    planner::dml::plan_insert(ins, catalog, &functions, temporal)?
                };
                plans.append(&mut dml_plans);
            }
            StatementKind::Update(stmt) => {
                valid_time::refuse_temporal_clause_on(stmt, temporal)?;
                let mut update_plans = planner::dml::plan_update(stmt, catalog)?;
                plans.append(&mut update_plans);
            }
            StatementKind::Delete(stmt) => {
                valid_time::refuse_temporal_clause_on(stmt, temporal)?;
                let mut delete_plans = planner::dml::plan_delete(stmt, catalog)?;
                plans.append(&mut delete_plans);
            }
            StatementKind::Truncate(stmt) => {
                let mut trunc_plans = planner::dml::plan_truncate_stmt(stmt, catalog)?;
                plans.append(&mut trunc_plans);
            }
            StatementKind::Merge(stmt) => {
                valid_time::refuse_temporal_clause_on(stmt, temporal)?;
                let mut merge_plans = planner::merge::plan_merge(stmt, catalog)?;
                plans.append(&mut merge_plans);
            }
            StatementKind::CreateIndex(ci) => {
                plans.push(planner::index_ddl::plan_create_index(ci)?);
            }
            StatementKind::DropIndex(stmt) => {
                plans.push(planner::index_ddl::plan_drop_index(stmt)?);
            }
            StatementKind::Other => {
                return Err(SqlError::Unsupported {
                    detail: format!("statement type: {stmt}"),
                });
            }
        }
    }

    for plan in &plans {
        planner::search_scope::refuse_row_scoped_search_functions(plan, &functions)?;
    }
    Ok(plans)
}

/// Plan one parsed array statement.
fn plan_array_statement(stmt: ArrayStatement, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    match stmt {
        ArrayStatement::Create(c) => Ok(vec![planner::array_ddl::plan_create_array(&c, catalog)?]),
        ArrayStatement::Drop(d) => Ok(vec![planner::array_ddl::plan_drop_array(&d)?]),
        ArrayStatement::Insert(i) => planner::array_dml::plan_insert_array(&i, catalog),
        ArrayStatement::Delete(d) => planner::array_dml::plan_delete_array(&d, catalog),
        ArrayStatement::Alter(a) => Ok(vec![planner::array_ddl::plan_alter_array(&a, catalog)?]),
    }
}

#[cfg(test)]
mod expression_parse_tests;
