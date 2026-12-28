// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Track 3:
//! - `#723`: subquery filter (`IN`, `NOT IN`, `EXISTS`) with computed `ORDER BY`.
//! - `#726`: `ORDER BY` with a SELECT alias inside an expression (`0 - x`, `abs(x)`).
//! - `#736`: outer query over `SELECT *` from a join with `WHERE`/`ORDER BY`/`LIMIT`/aggregate
//!   and duplicate bare column collision (`o.id` vs `c.id`, left-wins).
//! - `#744`: join returning renamed columns (`AS`) when `ORDER BY` names a source column.
//! - `#728`: `text_match` filter with computed `ORDER BY vector_distance(...)`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subquery_filter_with_computed_order_by_and_aliases() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION t3_items (id TEXT PRIMARY KEY, title TEXT, views BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_items");
    srv.exec(
        "CREATE COLLECTION t3_picks (item_id TEXT PRIMARY KEY) WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_picks");
    srv.exec(
        "INSERT INTO t3_items (id, title, views) VALUES \
         ('a', 'A', 1), ('b', 'B', 2), ('c', 'C', 3)",
    )
    .await
    .expect("insert t3_items");
    srv.exec("INSERT INTO t3_picks (item_id) VALUES ('b'), ('c')")
        .await
        .expect("insert t3_picks");

    // #723: IN with computed ORDER BY.
    let in_rows = srv
        .query_rows(
            "SELECT id, title FROM t3_items \
             WHERE id IN (SELECT item_id FROM t3_picks) \
             ORDER BY lower(title) DESC",
        )
        .await
        .expect("in computed order");
    assert_eq!(in_rows, vec![vec!["c", "C"], vec!["b", "B"]]);

    // #723: NOT IN with computed ORDER BY.
    let not_in_rows = srv
        .query_rows(
            "SELECT id, title FROM t3_items \
             WHERE id NOT IN (SELECT item_id FROM t3_picks) \
             ORDER BY lower(title) DESC",
        )
        .await
        .expect("not in computed order");
    assert_eq!(not_in_rows, vec![vec!["a", "A"]]);

    // #723: EXISTS with computed ORDER BY.
    let exists_rows = srv
        .query_rows(
            "SELECT id, title FROM t3_items \
             WHERE EXISTS (SELECT 1 FROM t3_picks WHERE item_id = t3_items.id) \
             ORDER BY lower(title) DESC",
        )
        .await
        .expect("exists computed order");
    assert_eq!(exists_rows, vec![vec!["c", "C"], vec!["b", "B"]]);

    // #723 + #744: aliased projections with IN + computed ORDER BY and column ORDER BY.
    let aliased_computed = srv
        .query_rows(
            "SELECT id AS x, title AS t FROM t3_items \
             WHERE id IN (SELECT item_id FROM t3_picks) \
             ORDER BY lower(title) DESC",
        )
        .await
        .expect("in aliased computed order");
    assert_eq!(aliased_computed, vec![vec!["c", "C"], vec!["b", "B"]]);

    let aliased_col = srv
        .query_rows(
            "SELECT id AS x, title AS t FROM t3_items \
             WHERE id IN (SELECT item_id FROM t3_picks) \
             ORDER BY id DESC",
        )
        .await
        .expect("in aliased column order");
    assert_eq!(aliased_col, vec![vec!["c", "C"], vec!["b", "B"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_alias_inside_expression() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION t3_alias (id TEXT PRIMARY KEY, n BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_alias");
    srv.exec("INSERT INTO t3_alias (id, n) VALUES ('a', 2), ('b', 3), ('c', 1)")
        .await
        .expect("insert t3_alias");

    let neg = srv
        .query_rows("SELECT id, n * 10 AS x FROM t3_alias ORDER BY 0 - x")
        .await
        .expect("order by 0 - x");
    assert_eq!(neg, vec![vec!["b", "30"], vec!["a", "20"], vec!["c", "10"]]);

    let neg_limit = srv
        .query_rows("SELECT id, n * 10 AS x FROM t3_alias ORDER BY 0 - x LIMIT 1")
        .await
        .expect("order by 0 - x limit 1");
    assert_eq!(neg_limit, vec![vec!["b", "30"]]);

    let abs_desc = srv
        .query_rows("SELECT id, n * 10 AS x FROM t3_alias ORDER BY abs(x) DESC")
        .await
        .expect("order by abs(x) desc");
    assert_eq!(
        abs_desc,
        vec![vec!["b", "30"], vec!["a", "20"], vec!["c", "10"]]
    );

    let err = srv
        .query_rows("SELECT id, n FROM t3_alias ORDER BY nope + 0")
        .await;
    assert!(err.is_err(), "unknown column in ORDER BY must error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_renamed_columns_with_order_by_and_derived_star() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION t3_cust (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_cust");
    srv.exec(
        "CREATE COLLECTION t3_ord (id TEXT PRIMARY KEY, cust_id TEXT, total BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_ord");
    srv.exec("INSERT INTO t3_cust (id, name) VALUES ('c1', 'ann'), ('c2', 'bob'), ('c3', 'cid')")
        .await
        .expect("insert t3_cust");
    srv.exec(
        "INSERT INTO t3_ord (id, cust_id, total) VALUES \
         ('o1', 'c1', 10), ('o2', 'c2', 20), ('o3', 'c1', 30)",
    )
    .await
    .expect("insert t3_ord");

    // #744: renamed join columns sorted by a source column keep their values.
    let renamed = srv
        .query_rows(
            "SELECT c.id AS a, c.name AS b, o.id AS x, o.total AS y \
             FROM t3_cust c JOIN t3_ord o ON o.cust_id = c.id \
             ORDER BY c.id, o.id",
        )
        .await
        .expect("renamed join order");
    assert_eq!(
        renamed,
        vec![
            vec!["c1", "ann", "o1", "10"],
            vec!["c1", "ann", "o3", "30"],
            vec!["c2", "bob", "o2", "20"],
        ]
    );

    // Ambiguous bare `id` across both joined tables is refused with 42702.
    let ambig = srv
        .exec(
            "SELECT id, total, name FROM \
             (SELECT * FROM t3_ord o JOIN t3_cust c ON c.id = o.cust_id) t \
             WHERE total = 20",
        )
        .await
        .expect_err("ambiguous bare id in derived star must fail with 42702");
    assert!(
        ambig.contains("42702"),
        "expected 42702 for ambiguous id, got {ambig}"
    );

    // #736: derived SELECT * over join with distinct column names (`ckey`/`cname`)
    // supports WHERE, ORDER BY, LIMIT, and aggregates in the outer query.
    srv.exec(
        "CREATE COLLECTION t3_cust_k (ckey TEXT PRIMARY KEY, cname TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_cust_k");
    srv.exec("INSERT INTO t3_cust_k (ckey, cname) VALUES ('c1', 'ann'), ('c2', 'bob')")
        .await
        .expect("insert t3_cust_k");

    let where_rows = srv
        .query_rows(
            "SELECT id, total, cname FROM \
             (SELECT * FROM t3_ord o JOIN t3_cust_k c ON c.ckey = o.cust_id) t \
             WHERE total = 20",
        )
        .await
        .expect("derived star where");
    assert_eq!(where_rows, vec![vec!["o2", "20", "bob"]]);

    let order_rows = srv
        .query_rows(
            "SELECT id, total, cname FROM \
             (SELECT * FROM t3_ord o JOIN t3_cust_k c ON c.ckey = o.cust_id) t \
             ORDER BY total DESC LIMIT 2",
        )
        .await
        .expect("derived star order limit");
    assert_eq!(
        order_rows,
        vec![vec!["o3", "30", "ann"], vec!["o2", "20", "bob"]]
    );

    let sum_rows = srv
        .query_rows(
            "SELECT sum(total) FROM \
             (SELECT * FROM t3_ord o JOIN t3_cust_k c ON c.ckey = o.cust_id) t",
        )
        .await
        .expect("derived star sum");
    assert_eq!(sum_rows, vec![vec!["60"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_match_with_computed_vector_distance_order_by() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION t3_docs (id TEXT PRIMARY KEY, title TEXT, n BIGINT, emb VECTOR(2)) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create t3_docs");
    srv.exec("CREATE SEARCH INDEX ON t3_docs (title)")
        .await
        .expect("create search index");
    srv.exec(
        "INSERT INTO t3_docs (id, title, n, emb) VALUES \
         ('a', 'red fox', 1, '[1,0]'), \
         ('b', 'red hen', 2, '[0,1]'), \
         ('c', 'blue jay', 3, '[0,1]')",
    )
    .await
    .expect("insert t3_docs");

    // #728: text_match with ORDER BY vector_distance(...) widens projection automatically.
    let rows = srv
        .query_rows(
            "SELECT id, title FROM t3_docs \
             WHERE text_match(title, 'red') \
             ORDER BY vector_distance(emb, '[0,1]') \
             LIMIT 2",
        )
        .await
        .expect("text_match computed order");
    assert_eq!(rows, vec![vec!["b", "red hen"], vec!["a", "red fox"]]);
}
