// SPDX-License-Identifier: BUSL-1.1

//! Positional keys over a star beside a SELECT alias, a grouped star and a
//! vector-search body, as in PostgreSQL.
//!
//! A position on a star column names the stored column, never an alias of
//! the same name. Each alias column shows its own value beside the stored
//! one. A grouped star lists its columns, each a GROUP BY key. A star over a
//! vector-search body lists only the body's SELECT list.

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

/// The column names and the rows `sql` returns.
async fn table(srv: &TestServer, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let columns = srv
        .query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    (columns, rows(srv, sql).await)
}

fn names(cells: &[&str]) -> Vec<String> {
    row(cells)
}

/// A position on a star column sorts by the stored column, never by a
/// SELECT alias of the same name. Sorting by the alias gives another order.
/// Each alias column shows its own value beside the stored one, renamed or
/// evaluated, on every shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_position_never_reads_an_alias_of_the_same_name() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let single = |alias: [&str; 5]| {
        vec![
            row(&["i1", "a", "20", alias[0]]),
            row(&["i2", "b", "10", alias[1]]),
            row(&["i3", "b", "30", alias[2]]),
            row(&["i4", "a", "5", alias[3]]),
            row(&["i5", "b", "1", alias[4]]),
        ]
    };
    for (sql, expected) in [
        (
            "SELECT *, qty AS k FROM pr_items ORDER BY 1",
            single(["20", "10", "30", "5", "1"]),
        ),
        (
            "SELECT *, qty * 10 AS k FROM pr_items ORDER BY 1",
            single(["200", "100", "300", "50", "10"]),
        ),
    ] {
        assert_eq!(
            table(&srv, sql).await,
            (names(&["k", "grp", "qty", "k"]), expected),
            "{sql}"
        );
    }

    let joined = |alias: [&str; 5]| {
        vec![
            row(&["i1", "a", "20", "a", "ay", alias[0]]),
            row(&["i2", "b", "10", "b", "bee", alias[1]]),
            row(&["i3", "b", "30", "b", "bee", alias[2]]),
            row(&["i4", "a", "5", "a", "ay", alias[3]]),
            row(&["i5", "b", "1", "b", "bee", alias[4]]),
        ]
    };
    for (sql, expected) in [
        (
            "SELECT *, g.label AS k FROM pr_items i JOIN pr_groups g ON i.grp = g.g ORDER BY 1",
            joined(["ay", "bee", "bee", "ay", "bee"]),
        ),
        (
            "SELECT *, i.qty + 1 AS k FROM pr_items i JOIN pr_groups g ON i.grp = g.g \
             ORDER BY 1",
            joined(["21", "11", "31", "6", "2"]),
        ),
    ] {
        assert_eq!(
            table(&srv, sql).await,
            (names(&["k", "grp", "qty", "g", "label", "k"]), expected),
            "{sql}"
        );
    }

    let lateral = "SELECT *, i.qty + 1 AS k FROM pr_items i, LATERAL (SELECT g.label \
                   FROM pr_groups g WHERE g.g = i.grp ORDER BY g.label LIMIT 1) x ORDER BY 1";
    assert_eq!(
        table(&srv, lateral).await,
        (
            names(&["k", "grp", "qty", "label", "k"]),
            vec![
                row(&["i1", "a", "20", "ay", "21"]),
                row(&["i2", "b", "10", "bee", "11"]),
                row(&["i3", "b", "30", "bee", "31"]),
                row(&["i4", "a", "5", "ay", "6"]),
                row(&["i5", "b", "1", "bee", "2"]),
            ]
        ),
        "{lateral}"
    );

    // DISTINCT ON (2) groups by the stored `grp`, not by the alias.
    let distinct = "SELECT DISTINCT ON (2) *, qty + 1 AS grp FROM pr_items ORDER BY 2, 3 DESC";
    assert_eq!(
        table(&srv, distinct).await,
        (
            names(&["k", "grp", "qty", "grp"]),
            vec![row(&["i1", "a", "20", "21"]), row(&["i3", "b", "30", "31"])]
        ),
        "{distinct}"
    );

    // A CTE body writes its alias beside its own star.
    let cte = "WITH c AS (SELECT *, qty * 10 AS k FROM pr_items) SELECT * FROM c ORDER BY 3";
    assert_eq!(
        table(&srv, cte).await,
        (
            names(&["k", "grp", "qty", "k"]),
            vec![
                row(&["i5", "b", "1", "10"]),
                row(&["i4", "a", "5", "50"]),
                row(&["i2", "b", "10", "100"]),
                row(&["i1", "a", "20", "200"]),
                row(&["i3", "b", "30", "300"]),
            ]
        ),
        "{cte}"
    );
}

/// A schemaless star lists each row's fields, and an alias of the same name
/// shows its own value beside the stored one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_alias_beside_a_star_shows_its_own_value() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pr_notes (id STRING NOT NULL PRIMARY KEY)",
            "INSERT INTO pr_notes (id, v) VALUES ('d2', 5)",
            "INSERT INTO pr_notes (id, v) VALUES ('d1', 9)",
            "INSERT INTO pr_notes (id, v) VALUES ('d3', 1)",
        ],
    )
    .await;
    let sql = "SELECT v, *, v * 2 AS id FROM pr_notes ORDER BY 1";
    assert_eq!(
        table(&srv, sql).await,
        (
            names(&["v", "id", "v", "id"]),
            vec![
                row(&["1", "d3", "1", "2"]),
                row(&["5", "d2", "5", "10"]),
                row(&["9", "d1", "9", "18"]),
            ]
        ),
        "{sql}"
    );
}

/// A grouped star lists its columns, each a GROUP BY key. A position counts
/// them, and an alias of a key's name shows its own value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_star_lists_its_columns() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT *, qty + 1 AS k FROM pr_items GROUP BY 1, 2, 3 ORDER BY 1";
    assert_eq!(
        table(&srv, sql).await,
        (
            names(&["k", "grp", "qty", "k"]),
            vec![
                row(&["i1", "a", "20", "21"]),
                row(&["i2", "b", "10", "11"]),
                row(&["i3", "b", "30", "31"]),
                row(&["i4", "a", "5", "6"]),
                row(&["i5", "b", "1", "2"]),
            ]
        ),
        "{sql}"
    );
}

/// A star over a vector-search body lists the body's SELECT list. The
/// search cells `distance` and `_surrogate` resolve by name, but the star
/// lists neither, so a position past the body's columns is `42P10`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_body_star_lists_only_its_select_list() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pr_vec (id TEXT PRIMARY KEY, tag TEXT, embedding VECTOR(3)) \
             WITH (engine = 'document_strict')",
            "CREATE VECTOR INDEX idx_pr_vec_emb ON pr_vec (embedding) METRIC COSINE DIM 3",
            "INSERT INTO pr_vec (id, tag, embedding) VALUES ('v1', 'c', '[0.1, 0.2, 0.3]')",
            "INSERT INTO pr_vec (id, tag, embedding) VALUES ('v2', 'a', '[0.3, 0.2, 0.1]')",
            "INSERT INTO pr_vec (id, tag, embedding) VALUES ('v3', 'b', '[0.2, 0.3, 0.1]')",
        ],
    )
    .await;
    let body = "SELECT id, tag FROM pr_vec \
                ORDER BY vector_distance(embedding, ARRAY[0.1, 0.2, 0.3]) LIMIT 3";
    for shape in [
        format!("SELECT * FROM ({body}) d"),
        format!("WITH d AS ({body}) SELECT * FROM d"),
    ] {
        let sql = format!("{shape} ORDER BY 2");
        assert_eq!(
            table(&srv, &sql).await,
            (
                names(&["id", "tag"]),
                vec![row(&["v2", "a"]), row(&["v3", "b"]), row(&["v1", "c"])]
            ),
            "{sql}"
        );
        let past = format!("{shape} ORDER BY 3");
        assert_eq!(
            refusal(&srv, &past).await,
            (
                "42P10".to_string(),
                "ORDER BY position 3 is not in select list".to_string()
            ),
            "{past}"
        );
    }
}

/// A WHERE subquery joins around the scan and emits only the outer rows. A
/// star beside an evaluated entry lists the outer collection's columns
/// alone, never the subquery's, and the alias shows its own value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_over_a_where_subquery_lists_only_the_outer_columns() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let bee = vec![
        row(&["i2", "b", "10", "11"]),
        row(&["i3", "b", "30", "31"]),
        row(&["i5", "b", "1", "2"]),
    ];
    let ay = vec![row(&["i1", "a", "20", "21"]), row(&["i4", "a", "5", "6"])];
    for (sql, expected) in [
        (
            "SELECT *, qty + 1 AS k FROM pr_items \
             WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY 1",
            &bee,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_items \
             WHERE grp NOT IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY 1",
            &ay,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_items WHERE EXISTS \
             (SELECT 1 FROM pr_groups g WHERE g.g = pr_items.grp AND g.label = 'ay') \
             ORDER BY 1",
            &ay,
        ),
    ] {
        assert_eq!(
            table(&srv, sql).await,
            (names(&["k", "grp", "qty", "k"]), expected.clone()),
            "{sql}"
        );
    }
}

/// The same over a schemaless collection, whose star lists each row's
/// fields. A position cannot count that star, so the rows sort by name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_star_over_a_where_subquery_lists_only_the_outer_fields() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION pr_free (k STRING NOT NULL PRIMARY KEY)",
            "INSERT INTO pr_free (k, grp, qty) VALUES ('i3', 'b', 30)",
            "INSERT INTO pr_free (k, grp, qty) VALUES ('i1', 'a', 20)",
            "INSERT INTO pr_free (k, grp, qty) VALUES ('i5', 'b', 1)",
            "INSERT INTO pr_free (k, grp, qty) VALUES ('i4', 'a', 5)",
            "INSERT INTO pr_free (k, grp, qty) VALUES ('i2', 'b', 10)",
        ],
    )
    .await;

    let bee = vec![
        row(&["i5", "b", "1", "2"]),
        row(&["i2", "b", "10", "11"]),
        row(&["i3", "b", "30", "31"]),
    ];
    let ay = vec![row(&["i4", "a", "5", "6"]), row(&["i1", "a", "20", "21"])];
    for (sql, expected) in [
        (
            "SELECT *, qty + 1 AS k FROM pr_free \
             WHERE grp IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY qty",
            &bee,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_free \
             WHERE grp NOT IN (SELECT g FROM pr_groups WHERE label = 'bee') ORDER BY qty",
            &ay,
        ),
        (
            "SELECT *, qty + 1 AS k FROM pr_free WHERE EXISTS \
             (SELECT 1 FROM pr_groups g WHERE g.g = pr_free.grp AND g.label = 'ay') \
             ORDER BY qty",
            &ay,
        ),
    ] {
        assert_eq!(
            table(&srv, sql).await,
            (names(&["k", "grp", "qty", "k"]), expected.clone()),
            "{sql}"
        );
    }
}
