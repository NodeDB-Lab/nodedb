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

/// A bare name in the inner ORDER BY binds inner-first, as in PostgreSQL:
/// to the inner relation when it declares the column, else to the outer
/// relation. A bare key naming an inner alias sorts by the aliased column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bare_inner_sort_key_binds_inner_first() {
    let srv = TestServer::start().await;
    seed_targets(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION lio_items (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i1', 'u1', 30)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i2', 'u1', 10)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i3', 'u1', 15)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i5', 'u2', 99)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i4', 'u2', 90)",
        ],
    )
    .await;

    // `lio_items` has no `target`, so the bare name reads the outer row.
    for lateral in [
        "WHERE i.cust_id = u.id ORDER BY abs(amount - target) LIMIT 1",
        "WHERE i.amount > 0 AND i.cust_id = u.id ORDER BY abs(i.amount - target) LIMIT 1",
    ] {
        let sql = format!(
            "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT i.amount \
             FROM lio_items i {lateral}) x ORDER BY u.id"
        );
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["u1", "10"]), row(&["u2", "90"])],
            "{sql}"
        );
    }
    let looped = "SELECT u.id, x.amount FROM lio_users u JOIN LATERAL (SELECT i.amount \
                  FROM lio_items i WHERE i.amount > 0 ORDER BY abs(amount - target) \
                  LIMIT 1) x ON true ORDER BY u.id";
    assert_eq!(
        rows(&srv, looped).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])],
        "{looped}"
    );

    // `lio_orders` declares `target`, so the bare name reads the inner row.
    let inner = "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT o.amount \
                 FROM lio_orders o WHERE o.cust_id = u.id ORDER BY abs(amount - target) \
                 LIMIT 1) x ORDER BY u.id";
    assert_eq!(
        rows(&srv, inner).await,
        vec![row(&["u1", "30"]), row(&["u2", "99"])],
        "{inner}"
    );

    // A bare key naming an inner alias sorts by the column it renames.
    let alias = "SELECT u.id, x.a FROM lio_users u, LATERAL (SELECT o.amount AS a \
                 FROM lio_orders o WHERE o.cust_id = u.id ORDER BY a LIMIT 1) x \
                 ORDER BY u.id";
    assert_eq!(
        rows(&srv, alias).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])],
        "{alias}"
    );
}

/// An inner relation with the outer relation's name hides it, as in
/// PostgreSQL: its qualifier reads the inner rows. An inner relation under
/// another alias leaves the outer name free, so that name reads the outer row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inner_relation_named_like_the_outer_one_reads_its_own_rows() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION lio_shadow (id TEXT PRIMARY KEY, k INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lio_shadow (id, k) VALUES ('b', 2)",
            "INSERT INTO lio_shadow (id, k) VALUES ('c', 3)",
            "INSERT INTO lio_shadow (id, k) VALUES ('a', 1)",
        ],
    )
    .await;

    // `lio_shadow.k` inside the subquery is the inner row's `k`, so every
    // outer row joins the one inner row with k = 1.
    let shadowed = "SELECT lio_shadow.id, s.id FROM lio_shadow, LATERAL (SELECT * \
                    FROM lio_shadow WHERE lio_shadow.k = 1) s ORDER BY lio_shadow.id";
    assert_eq!(
        rows(&srv, shadowed).await,
        vec![row(&["a", "a"]), row(&["b", "a"]), row(&["c", "a"])],
        "{shadowed}"
    );

    // `t` names only the outer relation, so `t.k` reads each outer row.
    let aliased = "SELECT t.id, s.id FROM lio_shadow t, LATERAL (SELECT u.id FROM \
                   lio_shadow u WHERE u.k > t.k ORDER BY u.k LIMIT 1) s ORDER BY t.id";
    assert_eq!(
        rows(&srv, aliased).await,
        vec![row(&["a", "b"]), row(&["b", "c"])],
        "{aliased}"
    );

    // An expression over a qualified inner column next to an outer column
    // filters each outer row's inner rows by the inner value.
    let expression = "SELECT t.id, s.id FROM lio_shadow t, LATERAL (SELECT u.id FROM \
                      lio_shadow u WHERE abs(u.k - 2) >= 1 AND u.k <> t.k) s \
                      ORDER BY t.id, s.id";
    assert_eq!(
        rows(&srv, expression).await,
        vec![
            row(&["a", "c"]),
            row(&["b", "a"]),
            row(&["b", "c"]),
            row(&["c", "a"]),
        ],
        "{expression}"
    );
}

/// The join evaluates the inner SELECT list per stored row, so a grouped
/// subquery has no group to fold. Each grouped shape refuses at plan time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_or_aggregate_subquery_is_refused() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for inner in [
        "SELECT COUNT(o.k) AS n FROM lie_orders o WHERE o.cust_id = u.id",
        "SELECT o.cust_id AS n FROM lie_orders o WHERE o.cust_id = u.id GROUP BY o.cust_id",
        "SELECT o.cust_id AS n FROM lie_orders o WHERE o.cust_id = u.id \
         GROUP BY o.cust_id HAVING COUNT(o.k) > 1",
    ] {
        let sql = format!("SELECT u.id, x.n FROM lie_users u JOIN LATERAL ({inner}) x ON true");
        srv.expect_error(&sql, "GROUP BY, HAVING or an aggregate")
            .await;
    }
}
