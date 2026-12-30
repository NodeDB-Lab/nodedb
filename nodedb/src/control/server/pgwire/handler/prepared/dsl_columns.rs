// SPDX-License-Identifier: BUSL-1.1

//! Result columns of a DSL statement, known at Parse.
//!
//! A DSL statement (`MATCH`, `GRAPH ...`, `SHOW ...`) has no logical plan, so
//! `plan_sql` yields no output schema for it. Its handler returns rows all the
//! same. Describe must announce those columns, because a client reads `DataRow`
//! messages against the `RowDescription` it received and rejects rows that
//! follow `NoData`.
//!
//! Each family below names its columns from the same function its handler
//! builds the rows from, so the announced list and the returned list cannot
//! drift. A statement no family covers keeps an empty list, and Describe
//! answers `NoData` for it.

use nodedb_sql::ddl_ast::{GraphStmt, NodedbStatement};

use super::statement::ResultColumn;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType};
use crate::control::server::shared::ddl::neutral::match_ops::match_column_names;

/// Whether the router answers `sql` by its text, before any SQL planning.
pub(super) fn router_claims(sql: &str) -> bool {
    crate::control::server::shared::ddl::neutral::router::describe_columns(sql).is_some()
}

/// Classify a parsed statement as DSL or planned SQL and compute its Describe
/// result columns.
pub(super) fn resolve_dsl(
    sql: &str,
    result_columns: Vec<ResultColumn>,
    is_dsl_fallback: bool,
    substituted_sql: &str,
) -> (bool, Vec<ResultColumn>) {
    let is_dsl = router_claims(sql) || (result_columns.is_empty() && is_dsl_fallback);
    let cols = if is_dsl {
        dsl_result_columns(substituted_sql)
    } else {
        result_columns
    };
    (is_dsl, cols)
}

/// The result columns of the DSL statement `sql`, or an empty list when the
/// statement returns no rows or no family covers it yet.
///
/// `sql` carries no `$N` placeholder: the caller replaced each one with `NULL`,
/// because the DSL parsers accept no placeholder and a column list does not
/// depend on the bound values.
fn skip_leading_ws_and_comments(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = rest.split_once('\n').map_or("", |(_, after)| after);
        } else if let Some(rest) = trimmed.strip_prefix("/*") {
            sql = rest.split_once("*/").map_or("", |(_, after)| after);
        } else {
            return trimmed;
        }
    }
}

fn is_graph_read_sql(sql: &str) -> bool {
    let mut words = skip_leading_ws_and_comments(sql).split_whitespace();
    words
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("GRAPH"))
        && words.next().is_some_and(|w| {
            w.eq_ignore_ascii_case("TRAVERSE")
                || w.eq_ignore_ascii_case("NEIGHBORS")
                || w.eq_ignore_ascii_case("PATH")
        })
}

fn is_graph_rag_fusion_sql(sql: &str) -> bool {
    let mut words = skip_leading_ws_and_comments(sql).split_whitespace();
    words
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("GRAPH"))
        && words.next().is_some_and(|w| w.eq_ignore_ascii_case("RAG"))
        && words
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("FUSION"))
}

fn graph_algo_name(sql: &str) -> Option<String> {
    let mut words = skip_leading_ws_and_comments(sql).split_whitespace();
    if !words.next()?.eq_ignore_ascii_case("GRAPH") {
        return None;
    }
    if !words.next()?.eq_ignore_ascii_case("ALGO") {
        return None;
    }
    Some(words.next()?.to_ascii_uppercase())
}

pub(super) fn dsl_result_columns(sql: &str) -> Vec<ResultColumn> {
    // The router recognises an introspection statement by its text.
    if let Some(spec) = crate::control::server::shared::ddl::neutral::router::describe_columns(sql)
    {
        return spec_columns(spec);
    }
    if is_graph_read_sql(sql) {
        return spec_columns(
            crate::control::server::shared::ddl::neutral::graph_ops::GRAPH_RESULT_COLUMNS,
        );
    }
    // `GRAPH ALGO`'s schema depends only on the algorithm keyword. Resolve it
    // before calling `ddl_ast::parse` because placeholder substitution turns
    // `FROM $1` into `FROM NULL`, which `Cursor::value` rejects.
    if let Some(algorithm) = graph_algo_name(sql)
        && let Some(names) =
            crate::control::server::shared::ddl::neutral::graph_ops::algo::algo_result_columns(
                &algorithm,
            )
    {
        return text_columns(names.into_iter().map(str::to_string).collect());
    }
    if is_graph_rag_fusion_sql(sql) {
        return crate::control::server::response_shape::compose::graph_rag::HIT_COLUMNS
            .iter()
            .map(|(name, ty)| ResultColumn {
                name: (*name).to_string(),
                lookup_key: (*name).to_string(),
                ty: *ty,
            })
            .collect();
    }
    let Some(Ok(statement)) = nodedb_sql::ddl_ast::parse(sql) else {
        return Vec::new();
    };
    if let Some(spec) =
        crate::control::server::shared::ddl::neutral::router::describe_typed(&statement)
    {
        return spec_columns(spec);
    }
    match statement {
        NodedbStatement::Graph(GraphStmt::MatchQuery { body, .. }) => {
            match crate::engine::graph::pattern::compiler::parse(&body) {
                Ok(query) => text_columns(match_column_names(&query)),
                Err(_) => Vec::new(),
            }
        }
        NodedbStatement::Graph(GraphStmt::GraphAlgo { algorithm, .. }) => {
            match crate::control::server::shared::ddl::neutral::graph_ops::algo::algo_result_columns(
                &algorithm,
            ) {
                Some(names) => text_columns(names.into_iter().map(str::to_string).collect()),
                None => Vec::new(),
            }
        }
        _ => Vec::new(),
    }
}

/// The result columns of a declared column list.
fn spec_columns(spec: &[ColumnSpec]) -> Vec<ResultColumn> {
    spec.iter()
        .map(|column| ResultColumn {
            name: column.name.to_string(),
            lookup_key: column.name.to_string(),
            ty: column.ty,
        })
        .collect()
}

/// Columns whose every cell is text, the shape a MATCH answers with.
fn text_columns(names: Vec<String>) -> Vec<ResultColumn> {
    names
        .into_iter()
        .map(|name| ResultColumn {
            lookup_key: name.clone(),
            name,
            ty: DdlColType::Text,
        })
        .collect()
}
