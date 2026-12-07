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
mod tests {
    use super::*;

    #[test]
    fn count_placeholders_basic() {
        assert_eq!(count_placeholders("SELECT $1, $2, $3"), 3);
        assert_eq!(count_placeholders("SELECT 1"), 0);
        assert_eq!(count_placeholders("WHERE id = $1 AND name = $1"), 1);
    }

    #[test]
    fn transaction_control_routes_through_execute_sql() {
        for sql in [
            "COMMIT AND CHAIN",
            "END AND CHAIN",
            "ROLLBACK AND CHAIN",
            "ABORT AND CHAIN",
            "BEGIN",
            "begin;",
            "START TRANSACTION",
            "COMMIT",
            "END",
            "ROLLBACK",
            "abort",
            "SAVEPOINT s1",
            "RELEASE SAVEPOINT s1",
            "ROLLBACK TO SAVEPOINT s1",
            "rollback to s1",
            "ROLLBACK TRANSACTION",
            "ROLLBACK WORK TO SAVEPOINT s1",
            "ABORT WORK",
            "COMMIT WORK",
            "END TRANSACTION;",
            "BEGIN WORK",
            "START TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY",
            "RELEASE s1",
        ] {
            assert!(
                is_dsl_statement(sql),
                "{sql} must route through execute_sql"
            );
            assert!(
                is_transaction_control_sql(sql),
                "{sql} must pass the aborted-block Parse gate"
            );
        }
        for sql in [
            "DISCARD ALL",
            "/* c */ DISCARD  ALL;",
            "discard plans",
            "DISCARD SEQUENCES",
            "DISCARD TEMP",
            "discard temporary",
        ] {
            assert!(
                is_dsl_statement(sql),
                "{sql} must route through execute_sql"
            );
            assert!(
                !is_transaction_control_sql(sql),
                "{sql} must remain blocked by the aborted-block Parse gate"
            );
        }
        assert!(!is_dsl_statement("SELECT 1"));
        assert!(!is_dsl_statement("BEGINNING"));
    }

    #[test]
    fn count_placeholders_malformed_body_unaffected() {
        assert_eq!(count_placeholders("SELECT $"), 0);
        assert_eq!(count_placeholders("SELECT $abc"), 0);
    }

    #[test]
    fn count_placeholders_bounded_against_absurd_index() {
        // Must not attempt a `Vec` sized off an attacker-controlled index
        // downstream — the shared scanner refuses to track it at all.
        assert_eq!(count_placeholders("SELECT $99999999999999"), 0);
        assert_eq!(count_placeholders("SELECT $65536"), 0);
        assert_eq!(count_placeholders("SELECT $65535"), 65535);
    }

    #[test]
    fn router_text_ddl_and_session_statements_classify_as_dsl() {
        for sql in [
            "CREATE ROLE analyst",
            "ALTER USER alice WITH PASSWORD 'secret'",
            "CREATE API KEY k1 FOR USER alice",
            "CREATE SERVICE ACCOUNT bot_acct",
            "CREATE TOPIC audit_events",
            "PUBLISH TO audit_events '{\"ok\":true}'",
            "REFRESH MATERIALIZED VIEW mv_orders",
            "CREATE SORTED INDEX sidx ON items (score DESC) KEY id",
            "CALL my_proc(1, 'x')",
            "USE DATABASE analytics",
            "LISTEN chan_a",
            "NOTIFY chan_a, 'hi'",
            "UNLISTEN chan_a",
            "SET client_encoding = 'UTF8'",
            "RESET client_encoding",
            "PREPARE q AS SELECT 1",
            "EXECUTE q",
            "DEALLOCATE q",
            "EXPLAIN SELECT 1",
            "/* comment */ DECLARE cur CURSOR FOR SELECT 1",
            "FETCH 1 FROM cur",
            "CLOSE cur",
            "LIVE SELECT * FROM items",
            "KILL 42",
            "SHOW CONNECTIONS",
            "CREATE TEMPORARY TABLE tmp_items (id INT)",
        ] {
            assert!(is_dsl_statement(sql), "{sql} must be recognized");
        }

        for sql in [
            "USE DATABASE analytics",
            "LISTEN chan_a",
            "NOTIFY chan_a",
            "UNLISTEN *",
            "SET work_mem = '64MB'",
            "RESET ALL",
            "PREPARE s1 AS SELECT 1",
            "EXECUTE s1",
            "DEALLOCATE ALL",
            "EXPLAIN SELECT * FROM items",
            "DECLARE c CURSOR FOR SELECT 1",
            "FETCH NEXT FROM c",
            "CLOSE ALL",
            "LIVE SELECT * FROM items",
            "KILL 7",
        ] {
            assert!(
                is_session_control_statement(sql),
                "{sql} must be classified as session control"
            );
        }

        for sql in [
            "SELECT 1",
            "SELECT * FROM items WHERE note = 'SET x = 1'",
            "SEARCH items USING VECTOR(emb, '[0.1, 0.2]') 'rust'",
            "INSERT INTO items (id, val) VALUES ('a', 1)",
            "BEGINNING",
        ] {
            assert!(!is_dsl_statement(sql), "{sql} must not be DSL passthrough");
        }
    }
}
