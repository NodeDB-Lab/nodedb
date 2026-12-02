// SPDX-License-Identifier: BUSL-1.1

//! The result columns of a statement the router answers with rows, known before
//! it runs.
//!
//! The router recognises most introspection statements by their text, so the
//! extended-protocol Describe cannot ask the typed parser which columns a
//! statement returns. [`describe_columns`] holds one arm per statement,
//! recognised by the same test its dispatch arm uses, and names the column list
//! the statement's handler builds its rows from. The wire test
//! `dsl_describe_columns` runs each statement both ways and compares, so an arm
//! that falls out of step with the router fails there.
//!
//! Each router file has one describer module, in the router's own arm order.

mod admin;
mod engine_ops;
mod introspection;
mod schema;
mod streaming;
mod typed;
mod versioning;

use crate::control::server::response_shape::types::ColumnSpec;

/// The declared columns of a statement the typed parser recognises, or `None`
/// when the statement is not listed.
pub fn describe_typed(
    statement: &nodedb_sql::ddl_ast::NodedbStatement,
) -> Option<&'static [ColumnSpec]> {
    typed::describe(statement)
}

/// The declared columns of the row-returning statement `sql`, or `None` when
/// the statement is not listed.
pub fn describe_columns(sql: &str) -> Option<&'static [ColumnSpec]> {
    let upper = sql.trim().to_uppercase();
    // The router's own order: the first arm that matches answers.
    admin::describe(&upper)
        .or_else(|| schema::describe(&upper))
        .or_else(|| streaming::describe(&upper))
        .or_else(|| versioning::describe(sql, &upper))
        .or_else(|| engine_ops::describe(sql, &upper))
        .or_else(|| introspection::describe(&upper))
}
