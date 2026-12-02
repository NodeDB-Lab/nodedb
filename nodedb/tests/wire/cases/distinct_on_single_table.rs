// SPDX-License-Identifier: BUSL-1.1

//! `DISTINCT ON` outside a join.
//!
//! Each group keeps its first row in ORDER BY order, as in PostgreSQL. This
//! holds over one collection, over a GROUP BY, in a CTE body, in a derived
//! table and in a WHERE subquery. Keys that do not match the leftmost ORDER
//! BY keys are SQLSTATE `42P10`. A star never returns the ranking key, and
//! the ranking reads NULLS FIRST / NULLS LAST. A window reads only the rows
//! a WHERE subquery keeps.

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

/// `dos_orders (k, cust_id, status, amount)`. Each customer's first inserted
/// order is neither its largest nor its smallest, so insertion order is never
/// the expected order.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION dos_orders (k TEXT PRIMARY KEY, cust_id TEXT, status TEXT, \
             amount INT) WITH (engine='document_strict')",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o1', 'c1', 'open', 20)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o2', 'c1', 'paid', 50)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o3', 'c1', 'open', 5)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o4', 'c2', 'paid', 7)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o5', 'c2', 'open', 30)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o7', 'c2', 'open', 9)",
            "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES ('o6', 'c3', 'open', 12)",
        ],
    )
    .await;
}

/// The largest order per customer.
fn largest() -> Vec<Vec<String>> {
    vec![row(&["c1", "50"]), row(&["c2", "30"]), row(&["c3", "12"])]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_group_keeps_its_first_row_in_order_by_order() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let desc = "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
                ORDER BY cust_id, amount DESC";
    assert_eq!(rows(&srv, desc).await, largest(), "{desc}");

    let asc = "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
               ORDER BY cust_id, amount";
    assert_eq!(
        rows(&srv, asc).await,
        vec![row(&["c1", "5"]), row(&["c2", "7"]), row(&["c3", "12"])],
        "{asc}"
    );

    // The ranking reads a column the SELECT list does not name.
    let hidden = "SELECT DISTINCT ON (cust_id) k FROM dos_orders ORDER BY cust_id, amount DESC";
    assert_eq!(
        rows(&srv, hidden).await,
        vec![row(&["o2"]), row(&["o5"]), row(&["o6"])],
        "{hidden}"
    );

    // The query's ORDER BY sorts the kept rows, and LIMIT cuts them.
    let reversed = "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
                    ORDER BY cust_id DESC, amount";
    assert_eq!(
        rows(&srv, reversed).await,
        vec![row(&["c3", "12"]), row(&["c2", "7"]), row(&["c1", "5"])],
        "{reversed}"
    );
    let limited = "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
                   ORDER BY cust_id, amount DESC LIMIT 2 OFFSET 1";
    assert_eq!(
        rows(&srv, limited).await,
        vec![row(&["c2", "30"]), row(&["c3", "12"])],
        "{limited}"
    );

    // Two keys: one row per (customer, status).
    let pair = "SELECT DISTINCT ON (cust_id, status) cust_id, status, amount FROM dos_orders \
                ORDER BY cust_id, status, amount DESC";
    assert_eq!(
        rows(&srv, pair).await,
        vec![
            row(&["c1", "open", "20"]),
            row(&["c1", "paid", "50"]),
            row(&["c2", "open", "30"]),
            row(&["c2", "paid", "7"]),
            row(&["c3", "open", "12"]),
        ],
        "{pair}"
    );

    // A position and an alias name the SELECT item, as ORDER BY does.
    let positional = "SELECT DISTINCT ON (1) cust_id AS c, amount FROM dos_orders \
                      ORDER BY c, amount DESC";
    assert_eq!(rows(&srv, positional).await, largest(), "{positional}");
    let qualified = "SELECT DISTINCT ON (o.cust_id) o.cust_id, o.amount FROM dos_orders o \
                     ORDER BY cust_id, o.amount DESC";
    assert_eq!(rows(&srv, qualified).await, largest(), "{qualified}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_on_without_order_by_keeps_one_row_per_group() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders";
    let mut kept = rows(&srv, sql).await;
    kept.sort();
    let customers: Vec<&str> = kept.iter().map(|r| r[0].as_str()).collect();
    assert_eq!(customers, ["c1", "c2", "c3"], "{sql}: {kept:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_list_returns_only_the_stored_columns() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT DISTINCT ON (cust_id) * FROM dos_orders ORDER BY cust_id, amount DESC";
    let columns = srv
        .query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(columns, ["k", "cust_id", "status", "amount"], "{sql}");
    assert_eq!(
        rows(&srv, sql).await,
        vec![
            row(&["o2", "c1", "paid", "50"]),
            row(&["o5", "c2", "open", "30"]),
            row(&["o6", "c3", "open", "12"]),
        ],
        "{sql}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_that_do_not_lead_the_order_by_are_42p10() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for sql in [
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders ORDER BY amount",
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders ORDER BY amount, cust_id",
        "SELECT DISTINCT ON (cust_id) cust_id, count(*) AS n FROM dos_orders \
         GROUP BY cust_id ORDER BY n",
    ] {
        srv.expect_error(sql, "42P10").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_over_groups_reads_the_group_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // The group with the most orders per customer, ties broken by status.
    let grouped = "SELECT DISTINCT ON (cust_id) cust_id, status, count(*) AS n FROM dos_orders \
                   GROUP BY cust_id, status ORDER BY cust_id, n DESC, status DESC";
    assert_eq!(
        rows(&srv, grouped).await,
        vec![
            row(&["c1", "open", "2"]),
            row(&["c2", "open", "2"]),
            row(&["c3", "open", "1"]),
        ],
        "{grouped}"
    );
    let fewest = "SELECT DISTINCT ON (cust_id) cust_id, status FROM dos_orders \
                  GROUP BY cust_id, status ORDER BY cust_id, count(*), status";
    assert_eq!(
        rows(&srv, fewest).await,
        vec![
            row(&["c1", "paid"]),
            row(&["c2", "paid"]),
            row(&["c3", "open"])
        ],
        "{fewest}"
    );

    // Plain DISTINCT removes the duplicate group rows before LIMIT cuts.
    let plain = "SELECT DISTINCT cust_id FROM dos_orders GROUP BY cust_id, status \
                 ORDER BY cust_id LIMIT 2";
    assert_eq!(
        rows(&srv, plain).await,
        vec![row(&["c1"]), row(&["c2"])],
        "{plain}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_on_in_a_nested_body_keeps_one_row_per_group() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let cte = "WITH top AS (SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
               ORDER BY cust_id, amount DESC) SELECT cust_id, amount FROM top ORDER BY cust_id";
    assert_eq!(rows(&srv, cte).await, largest(), "{cte}");

    let derived = "SELECT t.cust_id, t.amount FROM (SELECT DISTINCT ON (cust_id) cust_id, \
                   amount FROM dos_orders ORDER BY cust_id, amount DESC) AS t ORDER BY t.cust_id";
    assert_eq!(rows(&srv, derived).await, largest(), "{derived}");

    let over_derived = "SELECT DISTINCT ON (t.cust_id) t.cust_id, t.amount FROM (SELECT \
                        cust_id, amount FROM dos_orders) AS t ORDER BY t.cust_id, t.amount DESC";
    assert_eq!(rows(&srv, over_derived).await, largest(), "{over_derived}");

    let subquery = "SELECT k FROM dos_orders WHERE k IN (SELECT DISTINCT ON (cust_id) k \
                    FROM dos_orders ORDER BY cust_id, amount DESC) ORDER BY k";
    assert_eq!(
        rows(&srv, subquery).await,
        vec![row(&["o2"]), row(&["o5"]), row(&["o6"])],
        "{subquery}"
    );
}

/// `dos_vip (id)`: customers `c1` and `c3`.
async fn seed_vip(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION dos_vip (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            "INSERT INTO dos_vip (id) VALUES ('c3')",
            "INSERT INTO dos_vip (id) VALUES ('c1')",
        ],
    )
    .await;
}

/// A WHERE subquery joins around the scan. The ranking reads the joined
/// rows' fields, so each group still keeps its first row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_on_with_a_where_subquery_ranks_the_joined_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    seed_vip(&srv).await;

    let vip = vec![row(&["c1", "50"]), row(&["c3", "12"])];
    for sql in [
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
         WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY cust_id, amount DESC",
        "SELECT DISTINCT ON (o.cust_id) o.cust_id, o.amount FROM dos_orders o \
         WHERE o.cust_id IN (SELECT id FROM dos_vip) ORDER BY o.cust_id, o.amount DESC",
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM dos_orders \
         WHERE EXISTS (SELECT 1 FROM dos_vip v WHERE v.id = dos_orders.cust_id) \
         ORDER BY cust_id, amount DESC",
    ] {
        assert_eq!(rows(&srv, sql).await, vip, "{sql}");
    }
    let others = "SELECT DISTINCT ON (cust_id) cust_id, amount * 2 AS twice FROM dos_orders \
                  WHERE cust_id NOT IN (SELECT id FROM dos_vip) ORDER BY cust_id, amount DESC";
    assert_eq!(
        rows(&srv, others).await,
        vec![row(&["c2", "60"])],
        "{others}"
    );
}

/// A window reads only the rows a WHERE subquery keeps, as in PostgreSQL.
/// The VIP rows hold amounts 5, 12, 20 and 50. Every row adds 7, 9 and 30,
/// so a window over every stored row numbers them differently.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_reads_only_the_rows_a_where_subquery_keeps() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    seed_vip(&srv).await;

    let distinct_on = "SELECT DISTINCT ON (cust_id) cust_id, amount, \
                       row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                       WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY cust_id, amount DESC";
    assert_eq!(
        rows(&srv, distinct_on).await,
        vec![row(&["c1", "50", "4"]), row(&["c3", "12", "2"])],
        "{distinct_on}"
    );
    // The ranking reads the window's value.
    let by_window = "SELECT DISTINCT ON (cust_id) cust_id, \
                     row_number() OVER (ORDER BY amount DESC) AS rn FROM dos_orders \
                     WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY cust_id, rn";
    assert_eq!(
        rows(&srv, by_window).await,
        vec![row(&["c1", "1"]), row(&["c3", "3"])],
        "{by_window}"
    );

    let plain = "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                 WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY amount";
    let numbered = vec![
        row(&["5", "1"]),
        row(&["12", "2"]),
        row(&["20", "3"]),
        row(&["50", "4"]),
    ];
    assert_eq!(rows(&srv, plain).await, numbered, "{plain}");
    let exists = "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                  WHERE EXISTS (SELECT 1 FROM dos_vip v WHERE v.id = dos_orders.cust_id) \
                  ORDER BY rn DESC";
    let mut reversed = numbered.clone();
    reversed.reverse();
    assert_eq!(rows(&srv, exists).await, reversed, "{exists}");
    let anti = "SELECT k, row_number() OVER (PARTITION BY cust_id ORDER BY amount DESC) AS r \
                FROM dos_orders WHERE cust_id NOT IN (SELECT id FROM dos_vip) ORDER BY k";
    assert_eq!(
        rows(&srv, anti).await,
        vec![row(&["o4", "3"]), row(&["o5", "1"]), row(&["o7", "2"])],
        "{anti}"
    );
}

/// A star over a schemaless collection lists the stored columns and never
/// the key the ranking numbers rows under. The same holds over a join and a
/// UNION.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_star_never_returns_the_ranking_key() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION dos_docs (id STRING NOT NULL PRIMARY KEY)",
            "INSERT INTO dos_docs (id, grp, v) VALUES ('d1', 'g1', 5)",
            "INSERT INTO dos_docs (id, grp, v) VALUES ('d2', 'g1', 20)",
            "INSERT INTO dos_docs (id, grp, v) VALUES ('d3', 'g2', 7)",
        ],
    )
    .await;

    let single = "SELECT DISTINCT ON (grp) * FROM dos_docs ORDER BY grp, v DESC";
    let columns = srv
        .query_column_names(single)
        .await
        .unwrap_or_else(|e| panic!("{single}: {e}"));
    assert_eq!(columns, ["id", "grp", "v"], "{single}");
    assert_eq!(
        rows(&srv, single).await,
        vec![row(&["d2", "g1", "20"]), row(&["d3", "g2", "7"])],
        "{single}"
    );

    // UNION compares the rows a client sees, so the ranked row and the same
    // stored row are one row.
    let union = "WITH top AS (SELECT DISTINCT ON (grp) * FROM dos_docs ORDER BY grp, v DESC) \
                 SELECT * FROM top UNION SELECT * FROM dos_docs WHERE id = 'd2'";
    let mut unioned = rows(&srv, union).await;
    unioned.sort();
    assert_eq!(
        unioned,
        vec![row(&["d2", "g1", "20"]), row(&["d3", "g2", "7"])],
        "{union}"
    );

    let joined = "SELECT DISTINCT ON (d.grp) * FROM dos_docs d JOIN dos_orders o \
                  ON o.amount = d.v ORDER BY d.grp, d.v DESC";
    let columns = srv
        .query_column_names(joined)
        .await
        .unwrap_or_else(|e| panic!("{joined}: {e}"));
    assert!(
        columns.iter().all(|c| !c.starts_with('\0')),
        "{joined}: {columns:?}"
    );
    let joined_rows = rows(&srv, joined).await;
    assert_eq!(joined_rows.len(), 2, "{joined}: {joined_rows:?}");
    for cells in joined_rows {
        assert!(
            cells.iter().all(|c| !c.starts_with('\0')),
            "{joined}: {cells:?}"
        );
    }
}

/// `dos_nulls (k, grp, v)` with a NULL `v` in each group.
async fn seed_nulls(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION dos_nulls (k TEXT PRIMARY KEY, grp TEXT, v INT) \
             WITH (engine='document_strict')",
            "INSERT INTO dos_nulls (k, grp, v) VALUES ('n1', 'g1', NULL)",
            "INSERT INTO dos_nulls (k, grp, v) VALUES ('n2', 'g1', 3)",
            "INSERT INTO dos_nulls (k, grp, v) VALUES ('n3', 'g1', 5)",
            "INSERT INTO dos_nulls (k, grp, v) VALUES ('n4', 'g2', NULL)",
            "INSERT INTO dos_nulls (k, grp, v) VALUES ('n5', 'g2', 4)",
        ],
    )
    .await;
}

/// A window ORDER BY places NULLs where `NULLS FIRST` / `NULLS LAST` says,
/// else last ascending and first descending.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_order_reads_its_null_placement() {
    let srv = TestServer::start().await;
    seed_nulls(&srv).await;

    for (order, expected) in [
        ("v NULLS FIRST", ["1", "3", "5", "2", "4"]),
        ("v", ["4", "1", "3", "5", "2"]),
        ("v DESC NULLS LAST", ["4", "3", "1", "5", "2"]),
        ("v DESC", ["1", "5", "3", "2", "4"]),
    ] {
        let sql = format!(
            "SELECT k, row_number() OVER (ORDER BY {order}, k) AS rn FROM dos_nulls ORDER BY k"
        );
        let numbers: Vec<String> = rows(&srv, &sql)
            .await
            .into_iter()
            .map(|r| r[1].clone())
            .collect();
        assert_eq!(numbers, expected, "{sql}");
    }

    // DISTINCT ON ranks with the same placement: the largest value, not NULL.
    let sql = "SELECT DISTINCT ON (grp) grp, k FROM dos_nulls ORDER BY grp, v DESC NULLS LAST";
    assert_eq!(
        rows(&srv, sql).await,
        vec![row(&["g1", "n3"]), row(&["g2", "n5"])],
        "{sql}"
    );
    let default = "SELECT DISTINCT ON (grp) grp, k FROM dos_nulls ORDER BY grp, v DESC";
    assert_eq!(
        rows(&srv, default).await,
        vec![row(&["g1", "n1"]), row(&["g2", "n4"])],
        "{default}"
    );
}

/// One row per key, the first by ORDER BY, on a strict and a schemaless
/// collection alike. Plain DISTINCT over every column would keep three rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_on_keeps_one_row_per_key_on_every_document_engine() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION dos_strict (id TEXT PRIMARY KEY, k INT, v INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION dos_loose (id STRING NOT NULL PRIMARY KEY)",
        ],
    )
    .await;
    for table in ["dos_strict", "dos_loose"] {
        for (id, k, v) in [("r1", 1, 1), ("r2", 1, 2), ("r3", 2, 3)] {
            let insert = format!("INSERT INTO {table} (id, k, v) VALUES ('{id}', {k}, {v})");
            srv.exec(&insert)
                .await
                .unwrap_or_else(|e| panic!("{insert}: {e}"));
        }
        let sql = format!("SELECT DISTINCT ON (k) k, v FROM {table} ORDER BY k, v DESC");
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["1", "2"]), row(&["2", "3"])],
            "{sql}"
        );
    }
}
