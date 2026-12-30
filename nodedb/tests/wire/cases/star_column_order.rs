// SPDX-License-Identifier: BUSL-1.1

//! Pins the column order of `SELECT *` over pgwire.
//!
//! A relation that accepts no undeclared column returns its columns in
//! storage order, which is declaration order. A join returns the left
//! relation's columns, then the right relation's. A qualified star returns
//! only its own relation's columns. A schemaless relation keeps its identity
//! column first, then the rest in byte order. A named entry beside a star
//! keeps its SELECT-list place, and the star still lists every column.

use crate::harness::TestServer;

/// The wire column names of `sql`, in order.
async fn columns_of(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_star_returns_declaration_order_with_the_key_in_place() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_strict (b INT, a INT, id TEXT PRIMARY KEY) \
             WITH (engine='document_strict')",
            "INSERT INTO so_strict (b, a, id) VALUES (2, 1, 'r1')",
        ],
    )
    .await;

    assert_eq!(
        columns_of(&srv, "SELECT * FROM so_strict").await,
        ["b", "a", "id"]
    );
    let rows = srv
        .query_rows("SELECT * FROM so_strict")
        .await
        .unwrap_or_else(|e| panic!("strict star: {e}"));
    assert_eq!(rows, vec![vec!["2", "1", "r1"]], "cells follow the columns");

    // A star repeats a column an earlier entry already names.
    let sql = "SELECT a AS x, * FROM so_strict";
    assert_eq!(columns_of(&srv, sql).await, ["x", "b", "a", "id"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["1", "2", "1", "r1"]]);

    // A named column after the star keeps every stored column before it.
    let sql = "SELECT *, a FROM so_strict";
    assert_eq!(columns_of(&srv, sql).await, ["b", "a", "id", "a"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["2", "1", "r1", "1"]]);

    // An evaluated entry beside the star keeps the stored columns too.
    let sql = "SELECT upper(id) AS u, * FROM so_strict";
    assert_eq!(columns_of(&srv, sql).await, ["u", "b", "a", "id"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["R1", "2", "1", "r1"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_star_reads_the_real_key_under_the_declared_key() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_kv (k TEXT PRIMARY KEY, v BIGINT) WITH (engine='kv')",
            "INSERT INTO so_kv (k, v) VALUES ('k1', 7)",
        ],
    )
    .await;

    let sql = "SELECT * FROM so_kv";
    assert_eq!(columns_of(&srv, sql).await, ["k", "v"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["k1", "7"]]);

    // The named projection reads the same key value.
    let named = srv
        .query_rows("SELECT k FROM so_kv")
        .await
        .unwrap_or_else(|e| panic!("named key: {e}"));
    assert_eq!(named, vec![vec!["k1"]]);

    // A renamed column before the star keeps every stored column.
    let sql = "SELECT v AS n, * FROM so_kv";
    assert_eq!(columns_of(&srv, sql).await, ["n", "k", "v"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["7", "k1", "7"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_star_with_a_declared_non_id_key_lists_no_id() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_parts (qty INT, sku TEXT PRIMARY KEY) WITH (engine='columnar')",
            "INSERT INTO so_parts (qty, sku) VALUES (3, 'p1')",
        ],
    )
    .await;

    let sql = "SELECT * FROM so_parts";
    assert_eq!(columns_of(&srv, sql).await, ["qty", "sku"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["3", "p1"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_star_keeps_a_declared_key_in_its_declared_place() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_col (v BIGINT, id TEXT PRIMARY KEY, w TEXT) \
             WITH (engine='columnar')",
            "INSERT INTO so_col (v, id, w) VALUES (7, 'k1', 'x')",
        ],
    )
    .await;

    assert_eq!(
        columns_of(&srv, "SELECT * FROM so_col").await,
        ["v", "id", "w"]
    );
    let rows = srv
        .query_rows("SELECT * FROM so_col")
        .await
        .unwrap_or_else(|e| panic!("columnar star: {e}"));
    assert_eq!(rows, vec![vec!["7", "k1", "x"]], "cells follow the columns");

    // A renamed column before the star keeps every stored column.
    let sql = "SELECT v AS n, * FROM so_col";
    assert_eq!(columns_of(&srv, sql).await, ["n", "v", "id", "w"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["7", "7", "k1", "x"]]);
}

/// Two strict relations: `so_left (id, x)` and `so_right (k, lid, y)`, one
/// row each, joined on `so_right.lid = so_left.id`.
async fn seed_join(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION so_left (id TEXT PRIMARY KEY, x INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION so_right (k TEXT PRIMARY KEY, lid TEXT, y INT) \
             WITH (engine='document_strict')",
            "INSERT INTO so_left (id, x) VALUES ('l1', 10)",
            "INSERT INTO so_right (k, lid, y) VALUES ('r1', 'l1', 20)",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_star_returns_the_left_columns_then_the_right() {
    let srv = TestServer::start().await;
    seed_join(&srv).await;

    let sql = "SELECT * FROM so_left l JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, sql).await, ["id", "x", "k", "lid", "y"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["l1", "10", "r1", "l1", "20"]]);

    // A RIGHT JOIN runs with its sides swapped. The star still follows the
    // order the statement names the relations in.
    let right = "SELECT * FROM so_left l RIGHT JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, right).await, ["id", "x", "k", "lid", "y"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn qualified_join_star_returns_only_its_relation() {
    let srv = TestServer::start().await;
    seed_join(&srv).await;

    let sql = "SELECT r.* FROM so_left l JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, sql).await, ["k", "lid", "y"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["r1", "l1", "20"]]);

    // A qualified star beside a named column keeps both.
    let mixed = "SELECT l.*, r.y FROM so_left l JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, mixed).await, ["id", "x", "y"]);
    let rows = srv
        .query_rows(mixed)
        .await
        .unwrap_or_else(|e| panic!("{mixed}: {e}"));
    assert_eq!(rows, vec![vec!["l1", "10", "20"]]);

    // Two qualified stars return each relation once, in SELECT-list order.
    let both = "SELECT r.*, l.* FROM so_left l JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, both).await, ["k", "lid", "y", "id", "x"]);
    let rows = srv
        .query_rows(both)
        .await
        .unwrap_or_else(|e| panic!("{both}: {e}"));
    assert_eq!(rows, vec![vec!["r1", "l1", "20", "l1", "10"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn qualified_outer_join_star_returns_only_its_relation() {
    let srv = TestServer::start().await;
    seed_join(&srv).await;

    let left = "SELECT r.* FROM so_left l LEFT JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, left).await, ["k", "lid", "y"]);
    let rows = srv
        .query_rows(left)
        .await
        .unwrap_or_else(|e| panic!("{left}: {e}"));
    assert_eq!(rows, vec![vec!["r1", "l1", "20"]]);

    // A RIGHT JOIN runs with its sides swapped. The qualified star still
    // reaches the relation it names.
    let right = "SELECT l.* FROM so_left l RIGHT JOIN so_right r ON r.lid = l.id";
    assert_eq!(columns_of(&srv, right).await, ["id", "x"]);
    let rows = srv
        .query_rows(right)
        .await
        .unwrap_or_else(|e| panic!("{right}: {e}"));
    assert_eq!(rows, vec![vec!["l1", "10"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_star_puts_the_identity_first_then_byte_order() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_loose (sku STRING NOT NULL PRIMARY KEY, zeta STRING)",
            "INSERT INTO so_loose (sku, zeta, alpha) VALUES ('p1', 'z', 'a')",
        ],
    )
    .await;

    assert_eq!(
        columns_of(&srv, "SELECT * FROM so_loose").await,
        ["sku", "alpha", "zeta"]
    );

    // A named entry keeps its place. The star still lists every field.
    let sql = "SELECT sku AS s, * FROM so_loose";
    assert_eq!(columns_of(&srv, sql).await, ["s", "sku", "alpha", "zeta"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["p1", "p1", "a", "z"]]);

    // An evaluated entry is not a stored field, so the star leaves it out.
    let sql = "SELECT upper(zeta) AS u, * FROM so_loose";
    assert_eq!(columns_of(&srv, sql).await, ["u", "sku", "alpha", "zeta"]);
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![vec!["Z", "p1", "a", "z"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_of_undeclared_schemaless_and_declared_side_keeps_declared_order() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION so_sl",
            "INSERT INTO so_sl (id, g, s) VALUES ('s1', 'k', 'hi'), ('s2', 'nomatch', 'lo')",
            "CREATE COLLECTION so_decl (id TEXT PRIMARY KEY, g TEXT, name TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO so_decl (id, g, name) VALUES ('r1', 'k', 'alice')",
        ],
    )
    .await;

    for (sql, expected_cols, expected_rows) in [
        (
            "SELECT r.* FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "name"],
            vec![vec!["r1", "k", "alice"]],
        ),
        (
            "SELECT * FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "s", "id", "g", "name"],
            vec![vec!["s1", "k", "hi", "r1", "k", "alice"]],
        ),
        (
            "SELECT t.*, r.* FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "s", "id", "g", "name"],
            vec![vec!["s1", "k", "hi", "r1", "k", "alice"]],
        ),
        (
            "SELECT r.*, upper(t.s) AS u FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "name", "u"],
            vec![vec!["r1", "k", "alice", "HI"]],
        ),
        (
            "SELECT r.* FROM so_sl t JOIN so_decl r ON t.g = r.g ORDER BY r.id",
            vec!["id", "g", "name"],
            vec![vec!["r1", "k", "alice"]],
        ),
        (
            "SELECT * FROM so_sl t JOIN so_decl r ON t.g = r.g ORDER BY r.id",
            vec!["id", "g", "s", "id", "g", "name"],
            vec![vec!["s1", "k", "hi", "r1", "k", "alice"]],
        ),
        (
            "SELECT * FROM so_decl r JOIN so_sl t ON t.g = r.g",
            vec!["id", "g", "name", "id", "g", "s"],
            vec![vec!["r1", "k", "alice", "s1", "k", "hi"]],
        ),
        (
            "SELECT sub.* FROM so_sl t JOIN (SELECT name, id, g FROM so_decl) sub ON t.g = sub.g",
            vec!["name", "id", "g"],
            vec![vec!["alice", "r1", "k"]],
        ),
        (
            "SELECT * FROM so_sl t JOIN (SELECT name, id, g FROM so_decl) sub ON t.g = sub.g",
            vec!["id", "g", "s", "name", "id", "g"],
            vec![vec!["s1", "k", "hi", "alice", "r1", "k"]],
        ),
    ] {
        assert_eq!(columns_of(&srv, sql).await, expected_cols, "{sql}");
        let rows = srv
            .query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let expected: Vec<Vec<String>> = expected_rows
            .into_iter()
            .map(|r| r.into_iter().map(str::to_string).collect())
            .collect();
        assert_eq!(rows, expected, "{sql}");
    }

    // LEFT JOIN with an unmatched right row still emits the declared side in
    // declared order with NULLs.
    let left_sql = "SELECT * FROM so_sl t LEFT JOIN so_decl r ON t.g = r.g ORDER BY t.id";
    assert_eq!(
        columns_of(&srv, left_sql).await,
        ["id", "g", "s", "id", "g", "name"]
    );
    assert_eq!(
        srv.query_rows(left_sql).await.expect(left_sql),
        vec![
            vec!["s1", "k", "hi", "r1", "k", "alice"],
            vec!["s2", "nomatch", "lo", "", "", ""],
        ]
    );

    // Extended protocol agrees on both `r.*` and `*`.
    for (sql, expected_cols, expected_vals) in [
        (
            "SELECT r.* FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "name"],
            vec!["r1", "k", "alice"],
        ),
        (
            "SELECT * FROM so_sl t JOIN so_decl r ON t.g = r.g",
            vec!["id", "g", "s", "id", "g", "name"],
            vec!["s1", "k", "hi", "r1", "k", "alice"],
        ),
    ] {
        let stmt = srv.client.prepare(sql).await.expect(sql);
        let stmt_cols: Vec<&str> = stmt.columns().iter().map(|c| c.name()).collect();
        assert_eq!(stmt_cols, expected_cols, "prepare: {sql}");
        let rows = srv.client.query(&stmt, &[]).await.expect(sql);
        assert_eq!(rows.len(), 1, "query: {sql}");
        let vals: Vec<String> = (0..expected_cols.len()).map(|i| rows[0].get(i)).collect();
        assert_eq!(vals, expected_vals, "values: {sql}");
    }
}
