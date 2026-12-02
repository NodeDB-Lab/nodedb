// SPDX-License-Identifier: BUSL-1.1

//! Positional ORDER BY, GROUP BY and DISTINCT ON keys, as in PostgreSQL.
//!
//! `ORDER BY 2` names the second SELECT-list column. A `*` counts as the
//! columns it lists: one relation's in storage order, a join's left side
//! then right side. A position outside the list is SQLSTATE `42P10`. A
//! schemaless star has no fixed column list, so a position at or after it
//! is refused.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// The SQLSTATE and message of the refusal `sql` returns.
async fn refusal(srv: &TestServer, sql: &str) -> (String, String) {
    match srv.client.simple_query(sql).await {
        Ok(_) => panic!("{sql}: expected a refusal"),
        Err(error) => {
            let db = error
                .as_db_error()
                .unwrap_or_else(|| panic!("{sql}: {error:?}"));
            (db.code().code().to_string(), db.message().to_string())
        }
    }
}

/// `pr_items (k, grp, qty)` and `pr_groups (g, label)`. No column's sorted
/// order is the insertion order.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION pr_items (k TEXT PRIMARY KEY, grp TEXT, qty INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION pr_groups (g TEXT PRIMARY KEY, label TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO pr_items (k, grp, qty) VALUES ('i3', 'b', 30)",
            "INSERT INTO pr_items (k, grp, qty) VALUES ('i1', 'a', 20)",
            "INSERT INTO pr_items (k, grp, qty) VALUES ('i5', 'b', 1)",
            "INSERT INTO pr_items (k, grp, qty) VALUES ('i4', 'a', 5)",
            "INSERT INTO pr_items (k, grp, qty) VALUES ('i2', 'b', 10)",
            "INSERT INTO pr_groups (g, label) VALUES ('b', 'bee')",
            "INSERT INTO pr_groups (g, label) VALUES ('a', 'ay')",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_outside_the_select_list_is_42p10() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for (sql, message) in [
        (
            "SELECT k FROM pr_items ORDER BY 2",
            "ORDER BY position 2 is not in select list",
        ),
        (
            "SELECT k FROM pr_items ORDER BY 0",
            "ORDER BY position 0 is not in select list",
        ),
        (
            "SELECT k FROM pr_items ORDER BY -1",
            "ORDER BY position -1 is not in select list",
        ),
        (
            "SELECT * FROM pr_items ORDER BY 4",
            "ORDER BY position 4 is not in select list",
        ),
        (
            "SELECT grp, count(*) FROM pr_items GROUP BY 3",
            "GROUP BY position 3 is not in select list",
        ),
        (
            "SELECT DISTINCT ON (2) k FROM pr_items ORDER BY k",
            "DISTINCT ON position 2 is not in select list",
        ),
    ] {
        assert_eq!(
            refusal(&srv, sql).await,
            ("42P10".to_string(), message.to_string()),
            "{sql}"
        );
    }
    let (code, message) = refusal(&srv, "SELECT k FROM pr_items ORDER BY 1.5").await;
    assert_eq!(code, "42601", "{message}");
    assert!(
        message.contains("non-integer constant in ORDER BY"),
        "{message}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_names_its_select_item() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    assert_eq!(
        rows(&srv, "SELECT k, qty FROM pr_items ORDER BY 2 DESC").await,
        vec![
            row(&["i3", "30"]),
            row(&["i1", "20"]),
            row(&["i2", "10"]),
            row(&["i4", "5"]),
            row(&["i5", "1"]),
        ]
    );
    assert_eq!(
        rows(
            &srv,
            "SELECT grp, count(*) AS n FROM pr_items GROUP BY 1 ORDER BY 2 DESC, 1"
        )
        .await,
        vec![row(&["b", "3"]), row(&["a", "2"])]
    );
}

/// A star over one strict collection counts its columns in storage order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_counts_a_single_relation_star() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    assert_eq!(
        rows(&srv, "SELECT * FROM pr_items ORDER BY 3").await,
        vec![
            row(&["i5", "b", "1"]),
            row(&["i4", "a", "5"]),
            row(&["i2", "b", "10"]),
            row(&["i1", "a", "20"]),
            row(&["i3", "b", "30"]),
        ]
    );
    // `qty` is 1, and the star's `k`, `grp` and `qty` are 2 to 4.
    assert_eq!(
        rows(&srv, "SELECT qty, * FROM pr_items ORDER BY 4 DESC, 2").await,
        vec![
            row(&["30", "i3", "b", "30"]),
            row(&["20", "i1", "a", "20"]),
            row(&["10", "i2", "b", "10"]),
            row(&["5", "i4", "a", "5"]),
            row(&["1", "i5", "b", "1"]),
        ]
    );
    assert_eq!(
        rows(&srv, "SELECT * FROM pr_items ORDER BY 2, 3 DESC").await,
        vec![
            row(&["i1", "a", "20"]),
            row(&["i4", "a", "5"]),
            row(&["i3", "b", "30"]),
            row(&["i2", "b", "10"]),
            row(&["i5", "b", "1"]),
        ]
    );
    // DISTINCT ON counts the star the same way.
    assert_eq!(
        rows(
            &srv,
            "SELECT DISTINCT ON (2) * FROM pr_items ORDER BY 2, 3 DESC"
        )
        .await,
        vec![row(&["i1", "a", "20"]), row(&["i3", "b", "30"])]
    );
    // A star beside an evaluated entry: 2 is the star's `grp`, 4 the entry.
    assert_eq!(
        rows(&srv, "SELECT *, qty + 1 FROM pr_items ORDER BY 2, 3").await,
        vec![
            row(&["i4", "a", "5", "6"]),
            row(&["i1", "a", "20", "21"]),
            row(&["i5", "b", "1", "2"]),
            row(&["i2", "b", "10", "11"]),
            row(&["i3", "b", "30", "31"]),
        ]
    );
    assert_eq!(
        rows(&srv, "SELECT *, qty + 1 FROM pr_items ORDER BY 4 DESC").await,
        vec![
            row(&["i3", "b", "30", "31"]),
            row(&["i1", "a", "20", "21"]),
            row(&["i2", "b", "10", "11"]),
            row(&["i4", "a", "5", "6"]),
            row(&["i5", "b", "1", "2"]),
        ]
    );
    assert_eq!(
        refusal(&srv, "SELECT *, qty + 1 FROM pr_items ORDER BY 5").await,
        (
            "42P10".to_string(),
            "ORDER BY position 5 is not in select list".to_string()
        )
    );
}

/// A star over a join counts the left relation's columns, then the right
/// one's. A qualified star counts its own relation's columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_counts_a_join_star() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    assert_eq!(
        rows(
            &srv,
            "SELECT * FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 5 DESC, 3"
        )
        .await,
        vec![
            row(&["i5", "b", "1", "b", "bee"]),
            row(&["i2", "b", "10", "b", "bee"]),
            row(&["i3", "b", "30", "b", "bee"]),
            row(&["i4", "a", "5", "a", "ay"]),
            row(&["i1", "a", "20", "a", "ay"]),
        ]
    );
    assert_eq!(
        rows(
            &srv,
            "SELECT g.*, i.k FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 2, 3 DESC"
        )
        .await,
        vec![
            row(&["a", "ay", "i4"]),
            row(&["a", "ay", "i1"]),
            row(&["b", "bee", "i5"]),
            row(&["b", "bee", "i3"]),
            row(&["b", "bee", "i2"]),
        ]
    );
}

/// A star over a derived table or a CTE counts the body's columns in the
/// body's SELECT-list order, which is the order the response returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_counts_a_derived_table_star() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let by_qty = vec![
        row(&["1", "i5"]),
        row(&["5", "i4"]),
        row(&["10", "i2"]),
        row(&["20", "i1"]),
        row(&["30", "i3"]),
    ];
    let by_key = vec![
        row(&["20", "i1"]),
        row(&["10", "i2"]),
        row(&["30", "i3"]),
        row(&["5", "i4"]),
        row(&["1", "i5"]),
    ];
    for (sql, expected) in [
        (
            "SELECT * FROM (SELECT qty, k FROM pr_items) d ORDER BY 1",
            &by_qty,
        ),
        (
            "SELECT * FROM (SELECT qty, k FROM pr_items) d ORDER BY 2",
            &by_key,
        ),
        (
            "WITH d AS (SELECT qty, k FROM pr_items) SELECT * FROM d ORDER BY 2",
            &by_key,
        ),
    ] {
        let columns = srv
            .query_column_names(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(columns, ["qty", "k"], "{sql}");
        assert_eq!(&rows(&srv, sql).await, expected, "{sql}");
    }
}

/// A columnar star counts its declared columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_counts_a_columnar_star() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pr_metrics COLUMNS (id TEXT, v BIGINT) WITH (engine='columnar')",
            "INSERT INTO pr_metrics (id, v) VALUES ('m2', 7)",
            "INSERT INTO pr_metrics (id, v) VALUES ('m1', 40)",
            "INSERT INTO pr_metrics (id, v) VALUES ('m3', 12)",
        ],
    )
    .await;
    assert_eq!(
        rows(&srv, "SELECT * FROM pr_metrics ORDER BY 2 DESC").await,
        vec![row(&["m1", "40"]), row(&["m3", "12"]), row(&["m2", "7"])]
    );
}

/// A schemaless star has no fixed column list. A position before it still
/// names its item.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_position_at_or_after_a_schemaless_star_is_refused() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pr_docs (id STRING NOT NULL PRIMARY KEY)",
            "INSERT INTO pr_docs (id, v) VALUES ('d2', 5)",
            "INSERT INTO pr_docs (id, v) VALUES ('d1', 9)",
            "INSERT INTO pr_docs (id, v) VALUES ('d3', 1)",
        ],
    )
    .await;

    for sql in [
        "SELECT * FROM pr_docs ORDER BY 1",
        "SELECT id, * FROM pr_docs ORDER BY 2",
        "SELECT DISTINCT ON (1) * FROM pr_docs",
    ] {
        let (code, message) = refusal(&srv, sql).await;
        assert_eq!(code, "0A000", "{sql}: {message}");
        assert!(message.contains("position"), "{sql}: {message}");
        assert!(message.contains("no fixed column list"), "{sql}: {message}");
    }
    assert_eq!(
        rows(&srv, "SELECT v, * FROM pr_docs ORDER BY 1")
            .await
            .into_iter()
            .map(|cells| cells[0].clone())
            .collect::<Vec<_>>(),
        ["1", "5", "9"]
    );
}
