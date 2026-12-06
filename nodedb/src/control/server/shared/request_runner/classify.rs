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
mod tests {
    use super::*;

    #[test]
    fn crdt_apply_opens_implicit_txn_even_after_comments() {
        assert!(statement_opens_implicit_txn(
            "/* comment */ SELECT crdt_apply('c', 'k', 'aa')"
        ));
        assert!(statement_opens_implicit_txn(
            "SELECT  crdt_apply ('c', 'k', 'aa')"
        ));
        assert!(!statement_opens_implicit_txn("SELECT crdt_state('c', 'k')"));
    }

    #[test]
    fn set_and_plain_reads_do_not_open_implicit_txn() {
        assert!(!statement_opens_implicit_txn(
            "SET statement_timeout = '5s'"
        ));
        assert!(!statement_opens_implicit_txn("SET TENANT = 'acme'"));
        assert!(!statement_opens_implicit_txn(
            "SELECT 'INSERT' AS op, 1 AS x"
        ));
        assert!(!statement_opens_implicit_txn("SHOW COLLECTIONS"));
        assert!(!statement_opens_implicit_txn(
            "MATCH (x)-[:l]->(y) IN 'g' RETURN x"
        ));
        assert!(!statement_opens_implicit_txn(
            "GRAPH NEIGHBORS IN 'g' OF 'a'"
        ));
        assert!(!statement_opens_implicit_txn(
            "WITH cte AS (SELECT 1) SELECT * FROM cte"
        ));
    }

    #[test]
    fn writes_and_cte_writes_open_implicit_txn() {
        assert!(statement_opens_implicit_txn("INSERT INTO t VALUES (1)"));
        assert!(statement_opens_implicit_txn("CREATE COLLECTION c"));
        assert!(statement_opens_implicit_txn(
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'l'"
        ));
        assert!(statement_opens_implicit_txn("MOVE TENANT t1 TO node2"));
        assert!(!statement_opens_implicit_txn("MOVE FORWARD 1 IN cur"));
        assert!(statement_opens_implicit_txn(
            "WITH cte AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM cte"
        ));
    }

    #[test]
    fn discard_classification_handles_comments_and_spacing() {
        assert!(is_discard_all("DISCARD ALL"));
        assert!(is_discard_all("/* reset */ discard\n  all ;"));
        assert!(is_session_reset_statement("/* x */ DISCARD  ALL"));
        assert!(is_session_reset_statement("/* x */ USE DATABASE d2"));
        assert!(!is_discard_all("DISCARD PLANS"));
        assert!(!is_session_reset_statement("DISCARD PLANS"));
    }

    #[test]
    fn simple_dml_write_without_read_rejects_selects_and_reads() {
        assert!(is_simple_dml_write_without_read(
            "UPDATE ti_other SET v = 'new' WHERE v = 'old'"
        ));
        assert!(is_simple_dml_write_without_read("TRUNCATE ti_other"));
        assert!(!is_simple_dml_write_without_read("SELECT v FROM ti_other"));
        assert!(!is_simple_dml_write_without_read(
            "INSERT INTO a SELECT * FROM b"
        ));
        assert!(!is_simple_dml_write_without_read(
            "UPDATE a SET x = s.x FROM s WHERE a.id = s.id"
        ));
    }
}
