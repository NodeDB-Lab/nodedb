// SPDX-License-Identifier: BUSL-1.1

//! SQL-text utilities for `NodeDbQueryParser`.
//!
//! `parser.rs` calls these during Parse-message handling to classify a
//! statement and to count and neutralise its `$N` placeholders. Result-column
//! types come from the planner's `OutputSchema`, never from here.

use nodedb_sql::parser::preprocess::lex::{SqlSegment, first_sql_word, second_sql_word, segments};

/// Return true when `sql` is a pgwire session-control or shim command routed by
/// `execute_sql` rather than the SQL planner.
pub(super) fn is_session_control_statement(sql: &str) -> bool {
    let Some(first) = first_sql_word(sql) else {
        return false;
    };
    let upper = first.to_ascii_uppercase();
    match upper.as_str() {
        "LISTEN" | "NOTIFY" | "UNLISTEN" | "SET" | "RESET" | "PREPARE" | "EXECUTE"
        | "DEALLOCATE" | "EXPLAIN" | "DECLARE" | "FETCH" | "CLOSE" | "KILL" | "LIVE" => true,
        "MOVE" => !second_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("TENANT")),
        "CANCEL" => second_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("LIVE")),
        "USE" => second_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("DATABASE")),
        "SHOW" => second_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("CONNECTIONS")),
        "CREATE" => {
            second_sql_word(sql).is_some_and(|w| {
                w.eq_ignore_ascii_case("TEMP") || w.eq_ignore_ascii_case("TEMPORARY")
            }) && third_sql_word(sql).is_some_and(|w| w.eq_ignore_ascii_case("TABLE"))
        }
        "SELECT" => second_sql_word(sql).is_some_and(|w| {
            w.eq_ignore_ascii_case("CURRENT_SETTING")
                || w.eq_ignore_ascii_case("FACET_COUNTS")
                || w.eq_ignore_ascii_case("SEARCH_WITH_FACETS")
                || w.eq_ignore_ascii_case("_system.purge_collection")
        }),
        _ => false,
    }
}

fn third_sql_word(sql: &str) -> Option<&str> {
    let mut seen = 0u8;
    for seg in segments(sql) {
        if let SqlSegment::Text(t) = seg {
            let mut remaining = t;
            loop {
                let trimmed = remaining.trim_start();
                if trimmed.is_empty() {
                    break;
                }
                let end = trimmed
                    .find(|c: char| c.is_ascii_whitespace() || c == '(' || c == ';')
                    .unwrap_or(trimmed.len());
                if end == 0 {
                    break;
                }
                seen += 1;
                if seen == 3 {
                    return Some(&trimmed[..end]);
                }
                remaining = &trimmed[end..];
            }
        }
    }
    None
}

/// Return true if `sql` must route through `execute_sql` at Execute time
/// (transaction control, DISCARD, pgwire session control, or neutral DDL router).
pub(super) fn is_dsl_statement(sql: &str) -> bool {
    // Transaction control has no plan: the session handlers in `execute_sql`
    // own it, including in an aborted block.
    if is_transaction_control_sql(sql) {
        return true;
    }
    if nodedb_sql::classify_discard(sql).is_some()
        || crate::control::server::pgwire::handler::sql_prepared_parse::is_sql_prepared_command(sql)
    {
        return true;
    }
    if is_session_control_statement(sql) {
        return true;
    }
    crate::control::server::shared::ddl::neutral::router::is_neutral_ddl_statement(sql)
}

/// Return true if `sql` is transaction control. An aborted block admits a
/// Parse only for these: their session handlers own the aborted state.
/// The transaction-command arms of `execute_sql` classify with the same
/// function, so Parse and execution agree on every spelling.
pub(super) fn is_transaction_control_sql(sql: &str) -> bool {
    nodedb_sql::txn_control::classify(sql).is_some()
}

/// Replace each `$N` placeholder in `sql` with the literal `NULL`.
/// Used only for Parse-time schema inference — the real bound values
/// are substituted at Execute time.
pub(super) fn substitute_placeholders_with_null(sql: &str) -> String {
    let ranges = crate::control::server::shared::sql::placeholder::placeholder_ranges(sql);
    if ranges.is_empty() {
        return sql.to_owned();
    }
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    for (start, end, _idx) in ranges {
        out.push_str(&sql[cursor..start]);
        out.push_str("NULL");
        cursor = end;
    }
    out.push_str(&sql[cursor..]);
    out
}

/// Count $1, $2, ... placeholders in SQL text.
pub(super) fn count_placeholders(sql: &str) -> usize {
    let mut max_idx = 0usize;
    for (_, _, idx) in crate::control::server::shared::sql::placeholder::placeholder_ranges(sql) {
        if idx > max_idx {
            max_idx = max_idx.max(idx);
        }
    }
    max_idx
}

#[cfg(test)]
#[path = "parser_schema_tests.rs"]
mod tests;
