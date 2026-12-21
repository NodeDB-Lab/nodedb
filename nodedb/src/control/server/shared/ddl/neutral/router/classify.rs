// SPDX-License-Identifier: BUSL-1.1

//! Canonical statement classifier backed directly by the neutral DDL router.

use super::{
    describe_columns, dispatch, string_admin, string_engine_ops, string_introspection,
    string_schema, string_streaming, string_versioning,
};

/// Return `true` when the neutral DDL router handles `sql`.
///
/// Queries the router's own text predicates, `ddl_ast::parse`, write/copy
/// predicates, temporal/audit query-function parser, and `describe_columns` so
/// entrypoints stay aligned without duplicating keyword lists.
pub fn is_neutral_ddl_statement(sql: &str) -> bool {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return false;
    }
    let upper = trimmed.to_uppercase();
    if string_admin::recognizes(sql, &upper)
        || string_schema::recognizes(sql, &upper)
        || string_streaming::recognizes(sql, &upper)
        || string_versioning::recognizes(sql, &upper)
        || string_engine_ops::recognizes(sql, &upper)
        || string_introspection::recognizes(sql, &upper)
    {
        return true;
    }
    if nodedb_sql::ddl_ast::parse(sql).is_some() {
        return true;
    }
    dispatch::is_router_write_or_copy(sql, &upper)
        || nodedb_sql::parser::query_function::parse_query_function(sql).is_some()
        || describe_columns(sql).is_some()
}

#[cfg(test)]
#[path = "classify_tests.rs"]
mod tests;
