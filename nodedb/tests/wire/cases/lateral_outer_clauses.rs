// SPDX-License-Identifier: BUSL-1.1

//! The SELECT body's own clauses over a LATERAL join.
//!
//! WHERE, an inner join's ON predicate, ORDER BY, LIMIT, OFFSET, DISTINCT,
//! GROUP BY and aggregates apply to the joined rows, on the comma form and
//! on `JOIN LATERAL`, for the top-k, loop and hash-join plans.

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

/// `loc_users (id, name)` and `loc_orders (k, cust_id, amount)`.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION loc_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION loc_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO loc_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO loc_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO loc_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO loc_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO loc_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO loc_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO loc_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO loc_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
        ],
    )
    .await;
}

const TOP_1: &str = "LATERAL (SELECT o.amount FROM loc_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 1) x";
const TOP_2: &str = "LATERAL (SELECT o.amount FROM loc_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outer_where_filters_a_lateral_join() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // An outer-only predicate keeps one outer row, on both forms.
    let comma = format!("SELECT x.amount FROM loc_users u, {TOP_1} WHERE u.id = 'u1'");
    assert_eq!(rows(&srv, &comma).await, vec![row(&["30"])]);
    let joined = format!("SELECT x.amount FROM loc_users u JOIN {TOP_1} ON true WHERE u.id = 'u1'");
    assert_eq!(rows(&srv, &joined).await, vec![row(&["30"])]);

    // A predicate over the lateral relation filters the joined rows.
    let lateral_side = format!(
        "SELECT u.id, x.amount FROM loc_users u, {TOP_1} WHERE x.amount > 10 ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &lateral_side).await,
        vec![row(&["u1", "30"]), row(&["u2", "20"])]
    );

    // An inner join's ON predicate filters the joined rows too.
    let on = format!(
        "SELECT u.id, x.amount FROM loc_users u JOIN {TOP_1} ON x.amount > 10 ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &on).await,
        vec![row(&["u1", "30"]), row(&["u2", "20"])]
    );

    // The hash-join rewrite of an equi-correlated LATERAL with no LIMIT.
    let hash = "SELECT u.id, x.amount FROM loc_users u, \
                LATERAL (SELECT o.amount FROM loc_orders o WHERE o.cust_id = u.id) x \
                WHERE u.id = 'u2' ORDER BY x.amount";
    assert_eq!(
        rows(&srv, hash).await,
        vec![row(&["u2", "5"]), row(&["u2", "20"])]
    );

    // An uncorrelated LATERAL with a LIMIT runs as a loop.
    let looped = "SELECT u.id, x.amount FROM loc_users u JOIN LATERAL (SELECT o.amount \
                  FROM loc_orders o WHERE o.amount < 100 ORDER BY o.amount DESC LIMIT 1) x \
                  ON true WHERE u.id = 'u1'";
    assert_eq!(rows(&srv, looped).await, vec![row(&["u1", "30"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_limit_and_offset_bound_a_lateral_join() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = format!(
        "SELECT u.id, x.amount FROM loc_users u, {TOP_1} ORDER BY u.id DESC LIMIT 2 OFFSET 1"
    );
    assert_eq!(
        rows(&srv, &sql).await,
        vec![row(&["u2", "20"]), row(&["u1", "30"])]
    );

    // With a merged-row filter the tail sorts and bounds the same way.
    let filtered = format!(
        "SELECT u.id FROM loc_users u JOIN {TOP_2} ON true WHERE x.amount > 5 \
         ORDER BY x.amount DESC LIMIT 2"
    );
    assert_eq!(
        rows(&srv, &filtered).await,
        vec![row(&["u1"]), row(&["u2"])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_and_aggregates_read_the_lateral_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let distinct = format!("SELECT DISTINCT u.name FROM loc_users u, {TOP_2} ORDER BY u.name");
    assert_eq!(
        rows(&srv, &distinct).await,
        vec![row(&["ann"]), row(&["bob"]), row(&["cy"])]
    );

    let grouped = format!(
        "SELECT u.id, count(*) AS n, sum(x.amount) AS s FROM loc_users u, {TOP_2} \
         GROUP BY u.id ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &grouped).await,
        vec![
            row(&["u1", "2", "40"]),
            row(&["u2", "2", "25"]),
            row(&["u3", "1", "7"]),
        ]
    );

    let total =
        format!("SELECT count(*) AS n FROM loc_users u JOIN {TOP_2} ON true WHERE u.id <> 'u3'");
    assert_eq!(rows(&srv, &total).await, vec![row(&["4"])]);

    // A plain join removes its duplicate rows the same way.
    let joined = "SELECT DISTINCT u.name FROM loc_users u JOIN loc_orders o \
                  ON o.cust_id = u.id ORDER BY u.name";
    assert_eq!(
        rows(&srv, joined).await,
        vec![row(&["ann"]), row(&["bob"]), row(&["cy"])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outer_evaluated_entry_reads_the_lateral_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = format!("SELECT u.id, x.amount * 2 AS d FROM loc_users u, {TOP_1} WHERE u.id = 'u2'");
    assert_eq!(rows(&srv, &sql).await, vec![row(&["u2", "40"])]);
}

/// A computed ORDER BY key over a narrowing SELECT list sorts the merged
/// rows in a tail, on comma-LATERAL, on `JOIN LATERAL` and on a plain join.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_sort_key_orders_the_joined_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for from in [
        format!("FROM loc_users u, {TOP_2}"),
        format!("FROM loc_users u JOIN {TOP_2} ON true"),
    ] {
        let first = format!("SELECT x.amount {from} ORDER BY x.amount * -1 LIMIT 1");
        assert_eq!(rows(&srv, &first).await, vec![row(&["30"])], "{first}");
        let page = format!("SELECT x.amount {from} ORDER BY x.amount * -1 LIMIT 2 OFFSET 1");
        assert_eq!(
            rows(&srv, &page).await,
            vec![row(&["20"]), row(&["10"])],
            "{page}"
        );
    }

    let joined = "SELECT o.amount FROM loc_users u JOIN loc_orders o ON o.cust_id = u.id \
                  ORDER BY o.amount * -1 LIMIT 1";
    assert_eq!(rows(&srv, joined).await, vec![row(&["30"])]);
    let joined_page = "SELECT u.id FROM loc_users u JOIN loc_orders o ON o.cust_id = u.id \
                       ORDER BY o.amount * -1 LIMIT 2 OFFSET 1";
    assert_eq!(
        rows(&srv, joined_page).await,
        vec![row(&["u2"]), row(&["u1"])]
    );
}
