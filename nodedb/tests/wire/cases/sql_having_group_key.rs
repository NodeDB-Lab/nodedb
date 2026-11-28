// SPDX-License-Identifier: BUSL-1.1

//! HAVING and ORDER BY over a computed GROUP BY key read the key's value per
//! group, as in PostgreSQL.
//!
//! Each form runs on a schemaless and a strict document collection: the
//! expression as written, its SELECT alias, a positional GROUP BY, a
//! qualified column, and the key nested inside a larger expression. A column
//! that is neither grouped nor inside an aggregate is SQLSTATE `42803`.
//!
//! A SELECT-list item matches a computed key with or without the relation's
//! qualifier. `GROUP BY ALL` groups by every SELECT-list item that holds no
//! aggregate.

use crate::harness::TestServer;

/// The collections each case runs on, created by [`seed`].
const COLLECTIONS: [&str; 2] = ["hgk_docs", "hgk_strict"];

/// Create both collections with `t` values `X`, `x`, `Yy` and `abc`.
///
/// `lower(t)` groups them as `x` (2 rows), `yy` (1) and `abc` (1).
async fn seed(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION hgk_docs TYPE DOCUMENT SCHEMALESS",
        "CREATE COLLECTION hgk_strict (id STRING PRIMARY KEY, t STRING) \
         WITH (engine='document_strict')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for collection in COLLECTIONS {
        let sql = format!(
            "INSERT INTO {collection} (id, t) VALUES \
             ('r1', 'X'), ('r2', 'x'), ('r3', 'Yy'), ('r4', 'abc')"
        );
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The rows `sql` returns, in result order.
async fn rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The rows `sql` returns, sorted.
async fn sorted_rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = rows(server, sql).await;
    rows.sort();
    rows
}

/// `rows` as expected result rows.
fn expected(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|cells| cells.iter().map(|c| (*c).to_string()).collect())
        .collect()
}

/// Every HAVING form keeps exactly the group `x`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_reads_a_computed_key_in_every_form() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        for (group_by, having) in [
            ("lower(t)", "lower(t) = 'x'".to_string()),
            ("lower(t)", "l = 'x'".to_string()),
            ("1", "lower(t) = 'x'".to_string()),
            ("1", "l = 'x'".to_string()),
            ("l", "lower(t) = 'x'".to_string()),
            ("lower(t)", "LOWER(T) = 'x'".to_string()),
            ("lower(t)", format!("lower({c}.t) = 'x'")),
            ("lower(t)", "lower(t) || 'a' = 'xa'".to_string()),
        ] {
            let sql = format!(
                "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY {group_by} HAVING {having}"
            );
            assert_eq!(
                sorted_rows(&server, &sql).await,
                expected(&[&["x", "2"]]),
                "{sql}"
            );
        }
    }
}

/// A key nested inside a function keeps every group it matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_reads_a_key_nested_in_a_function() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        let sql = format!(
            "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) \
             HAVING length(lower(t)) > 1"
        );
        assert_eq!(
            sorted_rows(&server, &sql).await,
            expected(&[&["abc", "1"], &["yy", "1"]]),
            "{sql}"
        );
    }
}

/// ORDER BY reads the key as written and nested inside a function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_reads_a_computed_key() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        let sql =
            format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) ORDER BY lower(t)");
        assert_eq!(
            rows(&server, &sql).await,
            expected(&[&["abc", "1"], &["x", "2"], &["yy", "1"]]),
            "{sql}"
        );
        let sql = format!(
            "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) \
             ORDER BY length(lower({c}.t)) DESC"
        );
        assert_eq!(
            rows(&server, &sql).await,
            expected(&[&["abc", "1"], &["yy", "1"], &["x", "2"]]),
            "{sql}"
        );
    }
}

/// A column read outside its computed key has no value per group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ungrouped_column_in_having_is_a_grouping_error() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        let sql =
            format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) HAVING t = 'x'");
        let err = server
            .client
            .simple_query(&sql)
            .await
            .expect_err("an ungrouped HAVING column must fail");
        let db = err
            .as_db_error()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE on {err}"));
        assert_eq!(db.code().code(), "42803", "{sql}");
        assert_eq!(
            db.message(),
            format!(
                "column \"{c}.t\" must appear in the GROUP BY clause or be used in an \
                 aggregate function"
            ),
            "{sql}"
        );
    }
}

/// A SELECT item matches a computed key with or without the qualifier, as
/// written and nested inside a function.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_select_item_matches_a_key_with_or_without_its_qualifier() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        for (item, group_by, groups) in [
            ("lower(c.t)", "lower(t)", ["abc", "x", "yy"]),
            ("lower(t)", "lower(c.t)", ["abc", "x", "yy"]),
            ("upper(lower(c.t))", "lower(t)", ["ABC", "X", "YY"]),
            ("upper(lower(t))", "lower(c.t)", ["ABC", "X", "YY"]),
        ] {
            let sql = format!("SELECT {item}, count(*) FROM {c} c GROUP BY {group_by}");
            assert_eq!(
                sorted_rows(&server, &sql).await,
                expected(&[&[groups[0], "1"], &[groups[1], "2"], &[groups[2], "1"]]),
                "{sql}"
            );
        }
    }
}

/// Create `hgk_sums_docs` and `hgk_sums_strict` with `(t, n, v)` rows
/// `(a, 1, 10)`, `(a, 1, 5)` and `(b, 2, 7)`.
async fn seed_sums(server: &TestServer) -> [&'static str; 2] {
    for sql in [
        "CREATE COLLECTION hgk_sums_docs TYPE DOCUMENT SCHEMALESS",
        "CREATE COLLECTION hgk_sums_strict (id STRING PRIMARY KEY, t STRING, n INT, v INT) \
         WITH (engine='document_strict')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let collections = ["hgk_sums_docs", "hgk_sums_strict"];
    for collection in collections {
        let sql = format!(
            "INSERT INTO {collection} (id, t, n, v) VALUES \
             ('r1', 'a', 1, 10), ('r2', 'a', 1, 5), ('r3', 'b', 2, 7)"
        );
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    collections
}

/// `GROUP BY ALL` groups by each item without an aggregate, so HAVING binds
/// to the alias of a computed key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_by_all_binds_having_to_a_computed_key() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        let sql = format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY ALL HAVING l = 'x'");
        assert_eq!(
            sorted_rows(&server, &sql).await,
            expected(&[&["x", "2"]]),
            "{sql}"
        );
    }
}

/// `GROUP BY ALL` groups by every non-aggregate item in SELECT order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_by_all_groups_by_every_plain_item() {
    let server = TestServer::start().await;
    let collections = seed_sums(&server).await;

    for c in collections {
        let sql = format!("SELECT t, n, sum(v) FROM {c} GROUP BY ALL ORDER BY t");
        assert_eq!(
            rows(&server, &sql).await,
            expected(&[&["a", "1", "15"], &["b", "2", "7"]]),
            "{sql}"
        );
    }
}

/// `GROUP BY ALL` over aggregates only gives one group of every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_by_all_over_aggregates_only_is_one_group() {
    let server = TestServer::start().await;
    seed(&server).await;

    for c in COLLECTIONS {
        let sql = format!("SELECT count(*) FROM {c} GROUP BY ALL");
        assert_eq!(rows(&server, &sql).await, expected(&[&["4"]]), "{sql}");
    }
}
