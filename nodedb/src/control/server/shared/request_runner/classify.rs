// SPDX-License-Identifier: BUSL-1.1

//! Unquoted SQL keyword classification shared across multi-statement adapters.

use nodedb_sql::parser::preprocess::lex::{SqlSegment, segments};

/// Extract upper-cased unquoted SQL words from `sql`, ignoring comments,
/// string literals, and quoted identifiers.
pub(crate) fn unquoted_words(sql: &str) -> Vec<String> {
    let mut words = Vec::new();
    for seg in segments(sql) {
        if let SqlSegment::Text(text) = seg {
            let mut cur = String::new();
            for ch in text.chars() {
                if ch.is_ascii_alphanumeric() || ch == '_' {
                    cur.push(ch.to_ascii_uppercase());
                } else if !cur.is_empty() {
                    words.push(std::mem::take(&mut cur));
                }
            }
            if !cur.is_empty() {
                words.push(cur);
            }
        }
    }
    words
}

/// Trim leading whitespace and SQL comments (`-- ...`, `/* ... */`) from `sql`.
pub(crate) fn trim_leading_comments(sql: &str) -> &str {
    let base = sql.as_ptr() as usize;
    for seg in segments(sql) {
        if let SqlSegment::Text(text) = seg
            && !text.trim().is_empty()
        {
            let start = text.as_ptr() as usize - base;
            return sql[start..].trim();
        }
    }
    ""
}

/// Whether `sql` must open an implicit transaction block in a stateful
/// multi-statement simple-query batch (`pgwire` / stateful `native`).
///
/// Treats `SET` / `RESET` / `DISCARD` / `SHOW` / `EXPLAIN` / pure read queries
/// as non-write-opening so `SET TENANT` and session parameters work before
/// writes, while treating mutating `SELECT crdt_apply(...)` (and atomic KV /
/// transfer / rate reset calls) plus DML/DDL/CTE writes as write-opening so
/// they never commit silently outside the implicit transaction.
pub(crate) fn statement_opens_implicit_txn(sql: &str) -> bool {
    let words = unquoted_words(sql);
    let Some(first) = words.first().map(String::as_str) else {
        return false;
    };
    match first {
        "SET" | "RESET" | "DISCARD" | "SHOW" | "EXPLAIN" | "PREPARE" | "DEALLOCATE" | "DECLARE"
        | "FETCH" | "CLOSE" | "LISTEN" | "UNLISTEN" | "NOTIFY" | "VALUES" | "MATCH" | "SEARCH"
        | "LIVE" | "OPTIONAL" | "USE" => false,
        "MOVE" => words.get(1).map(String::as_str) == Some("TENANT"),
        "SELECT" => matches!(
            words.get(1).map(String::as_str),
            Some(
                "CRDT_APPLY"
                    | "KV_INCR"
                    | "KV_DECR"
                    | "KV_INCR_FLOAT"
                    | "KV_CAS"
                    | "KV_GETSET"
                    | "TRANSFER"
                    | "TRANSFER_ITEM"
                    | "RATE_RESET"
            )
        ),
        "GRAPH" => !matches!(
            words.get(1).map(String::as_str),
            Some("TRAVERSE" | "NEIGHBORS" | "PATH" | "ALGO" | "RAG" | "STATS")
        ),
        "WITH" => words[1..].iter().any(|w| {
            matches!(
                w.as_str(),
                "INSERT" | "UPDATE" | "DELETE" | "UPSERT" | "MERGE"
            )
        }),
        _ => true,
    }
}

/// Whether `sql` resets session state (`USE DATABASE` or `DISCARD ALL`).
pub(crate) fn is_session_reset_statement(sql: &str) -> bool {
    if is_discard_all(sql) {
        return true;
    }
    let words = unquoted_words(sql);
    matches!(
        (
            words.first().map(String::as_str),
            words.get(1).map(String::as_str)
        ),
        (Some("USE"), Some("DATABASE"))
    )
}

/// Whether `sql` is `DISCARD ALL`.
pub(crate) fn is_discard_all(sql: &str) -> bool {
    nodedb_sql::classify_discard(sql) == Some(nodedb_sql::DiscardTarget::All)
}

/// Whether `sql` looks like a pure DML write with no `SELECT` read clause
/// (used when gating edge-bearing `TRUNCATE` commit-cut eligibility).
pub(crate) fn is_simple_dml_write_without_read(sql: &str) -> bool {
    let words = unquoted_words(sql);
    let Some(first) = words.first().map(String::as_str) else {
        return false;
    };
    if !matches!(
        first,
        "TRUNCATE" | "INSERT" | "UPSERT" | "UPDATE" | "DELETE"
    ) {
        return false;
    }
    !words[1..].iter().any(|w| {
        matches!(w.as_str(), "SELECT" | "MATCH" | "SEARCH") || (first == "UPDATE" && w == "FROM")
    })
}

#[cfg(test)]
#[path = "classify_tests.rs"]
mod tests;
