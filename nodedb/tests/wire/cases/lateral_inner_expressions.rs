// SPDX-License-Identifier: BUSL-1.1

//! Expressions inside a LATERAL subquery.
//!
//! A computed inner ORDER BY key sorts each outer row's inner rows by its
//! value. An evaluated inner SELECT-list entry evaluates per inner row, on
//! the top-k plan, the loop plan and the shape that would be a hash join.
//! An inner sort key over an outer column reads the outer row.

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

/// `lie_users (id, bonus)` and `lie_orders (k, cust_id, amount)`. Each
/// customer's orders arrive largest first, so insertion order is never the
/// ascending order.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION lie_users (id TEXT PRIMARY KEY, bonus INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION lie_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lie_users (id, bonus) VALUES ('u1', 1)",
            "INSERT INTO lie_users (id, bonus) VALUES ('u2', 2)",
            "INSERT INTO lie_users (id, bonus) VALUES ('u3', 3)",
            "INSERT INTO lie_orders (k, cust_id, amount) VALUES ('o1', 'u1', 30)",
            "INSERT INTO lie_orders (k, cust_id, amount) VALUES ('o2', 'u1', 10)",
            "INSERT INTO lie_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO lie_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO lie_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_computed_inner_sort_key_orders_by_its_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // Top-k: the smallest amount per customer.
    let top_k = "SELECT u.id, x.amount FROM lie_users u, LATERAL (SELECT o.amount \
                 FROM lie_orders o WHERE o.cust_id = u.id ORDER BY o.amount * -1 DESC \
                 LIMIT 1) x ORDER BY u.id";
    assert_eq!(
        rows(&srv, top_k).await,
        vec![row(&["u1", "10"]), row(&["u2", "5"]), row(&["u3", "7"])]
    );

    // Loop: an uncorrelated LATERAL sorts its inner rows the same way.
    let looped = "SELECT x.amount FROM lie_users u JOIN LATERAL (SELECT o.amount \
                  FROM lie_orders o WHERE o.amount > 0 ORDER BY o.amount * -1 LIMIT 1) x \
                  ON true WHERE u.id = 'u1'";
    assert_eq!(rows(&srv, looped).await, vec![row(&["30"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evaluated_inner_entry_returns_its_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // Top-k.
    let top_k = "SELECT u.id, x.dbl FROM lie_users u, LATERAL (SELECT o.amount * 2 AS dbl \
                 FROM lie_orders o WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x \
                 ORDER BY u.id";
    assert_eq!(
        rows(&srv, top_k).await,
        vec![row(&["u1", "60"]), row(&["u2", "40"]), row(&["u3", "14"])]
    );

    // An inner ORDER BY on the alias sorts by the entry's value.
    let by_alias = "SELECT u.id, x.dbl FROM lie_users u, LATERAL (SELECT o.amount * 2 AS dbl \
                    FROM lie_orders o WHERE o.cust_id = u.id ORDER BY dbl LIMIT 1) x \
                    ORDER BY u.id";
    assert_eq!(
        rows(&srv, by_alias).await,
        vec![row(&["u1", "20"]), row(&["u2", "10"]), row(&["u3", "14"])]
    );

    // Loop.
    let looped = "SELECT x.dbl FROM lie_users u JOIN LATERAL (SELECT o.amount * 2 AS dbl \
                  FROM lie_orders o WHERE o.amount > 25) x ON true WHERE u.id = 'u1'";
    assert_eq!(rows(&srv, looped).await, vec![row(&["60"])]);

    // The equi-correlated shape with no LIMIT.
    let unbounded = "SELECT u.id, x.dbl FROM lie_users u JOIN LATERAL (SELECT o.amount * 2 \
                     AS dbl FROM lie_orders o WHERE o.cust_id = u.id) x ON true \
                     WHERE u.id = 'u2' ORDER BY x.dbl";
    assert_eq!(
        rows(&srv, unbounded).await,
        vec![row(&["u2", "10"]), row(&["u2", "40"])]
    );
}

/// A clause over `x.<evaluated alias>` reads the entry's value on the
/// hash-join, top-k and loop plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clauses_over_an_evaluated_inner_alias_read_its_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let shapes = [
        // Hash join: equi-correlated, no LIMIT.
        "LATERAL (SELECT o.amount * 2 AS dbl FROM lie_orders o WHERE o.cust_id = u.id) x",
        // Top-k.
        "LATERAL (SELECT o.amount * 2 AS dbl FROM lie_orders o WHERE o.cust_id = u.id \
         ORDER BY o.amount DESC LIMIT 5) x",
        // Loop: a non-equality correlation.
        "LATERAL (SELECT o.amount * 2 AS dbl FROM lie_orders o WHERE o.cust_id = u.id \
         AND o.amount > u.bonus) x",
    ];
    for lateral in shapes {
        let from = format!("FROM lie_users u JOIN {lateral} ON true");
        let ordered = format!("SELECT u.id, x.dbl {from} WHERE u.id = 'u2' ORDER BY x.dbl");
        assert_eq!(
            rows(&srv, &ordered).await,
            vec![row(&["u2", "10"]), row(&["u2", "40"])],
            "{ordered}"
        );
        let filtered = format!("SELECT u.id {from} WHERE x.dbl > 30 ORDER BY u.id");
        assert_eq!(
            rows(&srv, &filtered).await,
            vec![row(&["u1"]), row(&["u2"])],
            "{filtered}"
        );
        let grouped =
            format!("SELECT x.dbl > 15 AS big, count(*) AS n {from} GROUP BY 1 ORDER BY n");
        assert_eq!(rows(&srv, &grouped).await.len(), 2, "{grouped}");
        let distinct = format!("SELECT DISTINCT x.dbl {from} WHERE x.dbl < 20 ORDER BY x.dbl");
        assert_eq!(
            rows(&srv, &distinct).await,
            vec![row(&["10"]), row(&["14"])],
            "{distinct}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evaluated_inner_entry_keeps_apart_from_stored_columns() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // The alias names a stored column: each output reads its own value.
    let shadow = "SELECT x.amount, x.raw FROM lie_users u, LATERAL (SELECT o.amount * 2 \
                  AS amount, o.amount AS raw FROM lie_orders o WHERE o.cust_id = u.id \
                  ORDER BY o.amount DESC LIMIT 1) x WHERE u.id = 'u1'";
    assert_eq!(rows(&srv, shadow).await, vec![row(&["60", "30"])]);

    // `x.*` lists the inner SELECT list, the evaluated entry included.
    let star = "SELECT x.* FROM lie_users u, LATERAL (SELECT o.k, o.amount * 2 AS dbl \
                FROM lie_orders o WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x \
                WHERE u.id = 'u1'";
    let columns = srv
        .query_column_names(star)
        .await
        .unwrap_or_else(|e| panic!("{star}: {e}"));
    assert_eq!(columns, ["k", "dbl"]);
    assert_eq!(rows(&srv, star).await, vec![row(&["o1", "60"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evaluated_inner_entry_reads_the_outer_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT x.t FROM lie_users u, LATERAL (SELECT o.amount + u.bonus AS t \
               FROM lie_orders o WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x \
               WHERE u.id = 'u2'";
    assert_eq!(rows(&srv, sql).await, vec![row(&["22"])]);
}

/// `lio_users (id, target)` and `lio_orders (k, cust_id, amount, target)`.
/// Both sides carry a `target` column, so a key that reads the inner field
/// instead of the outer one picks another row. Insertion order is never the
/// expected order.
async fn seed_targets(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION lio_users (id TEXT PRIMARY KEY, target INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION lio_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT, \
             target INT) WITH (engine='document_strict')",
            "INSERT INTO lio_users (id, target) VALUES ('u1', 12)",
            "INSERT INTO lio_users (id, target) VALUES ('u2', 92)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o1', 'u1', 30, 0)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o2', 'u1', 10, 100)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o3', 'u1', 15, 50)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o5', 'u2', 99, 99)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o4', 'u2', 90, 200)",
        ],
    )
    .await;
}

/// An inner sort key that reads an outer column reads the outer row's value,
/// never the inner field of the same name. Holds on the top-k and loop plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inner_sort_key_reads_the_outer_row() {
    let srv = TestServer::start().await;
    seed_targets(&srv).await;

    // Top-k: the order closest to each customer's target.
    let closest = "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT o.amount \
                   FROM lio_orders o WHERE o.cust_id = u.id \
                   ORDER BY abs(o.amount - u.target) LIMIT 1) x ORDER BY u.id";
    assert_eq!(
        rows(&srv, closest).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])]
    );

    // Top-k: a plain outer column ties every inner row, so the next key decides.
    let plain = "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT o.amount \
                 FROM lio_orders o WHERE o.cust_id = u.id \
                 ORDER BY u.target, o.amount LIMIT 1) x ORDER BY u.id";
    assert_eq!(
        rows(&srv, plain).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])]
    );

    // Loop: an uncorrelated LATERAL reads every order for each customer.
    let looped_closest = "SELECT u.id, x.amount FROM lio_users u JOIN LATERAL \
                          (SELECT o.amount FROM lio_orders o WHERE o.amount > 0 \
                          ORDER BY abs(o.amount - u.target) LIMIT 1) x ON true ORDER BY u.id";
    assert_eq!(
        rows(&srv, looped_closest).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])]
    );

    let looped_plain = "SELECT u.id, x.amount FROM lio_users u JOIN LATERAL \
                        (SELECT o.amount FROM lio_orders o WHERE o.amount > 0 \
                        ORDER BY u.target, o.amount DESC LIMIT 1) x ON true ORDER BY u.id";
    assert_eq!(
        rows(&srv, looped_plain).await,
        vec![row(&["u1", "99"]), row(&["u2", "99"])]
    );
}
