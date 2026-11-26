// SPDX-License-Identifier: BUSL-1.1

//! WHERE scalar subqueries: the star lists the outer rows' columns only,
//! an aggregate counts the rows the comparison keeps, an empty scalar is
//! NULL, and a scalar of more than one row is SQLSTATE `21000`.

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

async fn names(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

fn cols(cells: &[&str]) -> Vec<String> {
    row(cells)
}

const ORDERS: [&str; 5] = [
    "('o1', 'u1', 10)",
    "('o2', 'u1', 30)",
    "('o3', 'u2', 20)",
    "('o4', 'u2', 5)",
    "('o5', 'u3', 7)",
];

/// `sss_users (id, name)`, `sss_orders (k, cust_id, amount)` and
/// `sss_tags (t, user_id, tag)` as strict collections, plus
/// `sss_orders_free` holding the same orders schemalessly.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION sss_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION sss_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION sss_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION sss_orders_free (k STRING NOT NULL PRIMARY KEY)",
            "INSERT INTO sss_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO sss_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO sss_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO sss_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO sss_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
        ],
    )
    .await;
    for collection in ["sss_orders", "sss_orders_free"] {
        for values in ORDERS {
            let sql = format!("INSERT INTO {collection} (k, cust_id, amount) VALUES {values}");
            srv.exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    }
}

/// A star over a single-table read lists the columns the same star lists
/// with no subquery, in the same order, never the scalar's value.
///
/// A strict star lists the declared columns. A schemaless star lists the
/// identity key, then the other keys in byte order, since a schemaless body
/// keeps no field order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_over_one_table_lists_only_its_columns() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    for (collection, columns, kept) in [
        ("sss_orders", ["k", "cust_id", "amount"], ["o2", "u1", "30"]),
        (
            "sss_orders_free",
            ["k", "amount", "cust_id"],
            ["o2", "30", "u1"],
        ),
    ] {
        let sql = format!(
            "SELECT * FROM {collection} WHERE amount > \
             (SELECT max(o.amount) FROM {collection} o WHERE o.cust_id = 'u2')"
        );
        // max(amount) for u2 is 20, so the plain read keeps the same row.
        let plain = format!("SELECT * FROM {collection} WHERE amount > 20");
        assert_eq!(names(&srv, &sql).await, names(&srv, &plain).await, "{sql}");
        assert_eq!(names(&srv, &sql).await, cols(&columns), "{sql}");
        assert_eq!(rows(&srv, &sql).await, rows(&srv, &plain).await, "{sql}");
        assert_eq!(rows(&srv, &sql).await, vec![row(&kept)], "{sql}");
    }
}

/// A star over a FROM join lists both joined tables, never the scalar.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_over_a_join_lists_both_tables_only() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT * FROM sss_users u JOIN sss_tags g ON g.user_id = u.id \
               WHERE u.id > (SELECT min(t.user_id) FROM sss_tags t)";
    assert_eq!(
        names(&srv, sql).await,
        cols(&["id", "name", "t", "user_id", "tag"])
    );
    assert_eq!(
        rows(&srv, sql).await,
        vec![row(&["u2", "bob", "t2", "u2", "silver"])]
    );
}

/// A star over a LATERAL join lists the outer table and the LATERAL list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_star_over_a_lateral_join_lists_both_sides_only() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT * FROM sss_users u, LATERAL (SELECT o.amount FROM sss_orders o \
               WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x \
               WHERE x.amount > (SELECT min(amount) FROM sss_orders) ORDER BY u.id";
    assert_eq!(names(&srv, sql).await, cols(&["id", "name", "amount"]));
    assert_eq!(
        rows(&srv, sql).await,
        vec![
            row(&["u1", "ann", "30"]),
            row(&["u2", "bob", "20"]),
            row(&["u3", "cy", "7"]),
        ]
    );
}

/// The comparison drops rows before the aggregate counts or groups them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_counts_the_rows_the_comparison_keeps() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // avg(amount) is 14.4, so o2 and o3 pass.
    assert_eq!(
        rows(
            &srv,
            "SELECT count(*) AS n FROM sss_orders \
             WHERE amount > (SELECT avg(amount) FROM sss_orders)"
        )
        .await,
        vec![row(&["2"])]
    );
    // min(amount) is 5, so every order but o4 passes.
    assert_eq!(
        rows(
            &srv,
            "SELECT cust_id, count(*) AS n FROM sss_orders \
             WHERE amount > (SELECT min(amount) FROM sss_orders) \
             GROUP BY cust_id ORDER BY cust_id"
        )
        .await,
        vec![row(&["u1", "2"]), row(&["u2", "1"]), row(&["u3", "1"])]
    );
}

/// An empty scalar is NULL, so the comparison keeps no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_scalar_keeps_no_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount > \
             (SELECT max(amount) FROM sss_orders WHERE cust_id = 'zz')"
        )
        .await,
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount > \
             (SELECT amount FROM sss_orders WHERE cust_id = 'zz')"
        )
        .await,
        Vec::<Vec<String>>::new()
    );
}

/// A scalar that names an outer column reads its own value, never the outer
/// row's column of the same name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_named_like_an_outer_column_reads_its_own_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // o4's amount is 5.
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount > \
             (SELECT amount FROM sss_orders WHERE k = 'o4') ORDER BY k"
        )
        .await,
        vec![row(&["o1"]), row(&["o2"]), row(&["o3"]), row(&["o5"])]
    );
}

/// Two scalars in one WHERE each read their own value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_scalars_in_one_where_read_their_own_values() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // min is 5 and max is 30.
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount > (SELECT min(amount) FROM sss_orders) \
             AND amount < (SELECT max(amount) FROM sss_orders) ORDER BY k"
        )
        .await,
        vec![row(&["o1"]), row(&["o3"]), row(&["o5"])]
    );
}

/// The value of every scalar shape reaches the comparison: an expression
/// over an aggregate, a sorted and limited column, and an expression over a
/// column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_scalar_shape_yields_its_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // avg is 14.4, which rounds to 14.
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount > \
             (SELECT ROUND(avg(o.amount)) FROM sss_orders o) ORDER BY k"
        )
        .await,
        vec![row(&["o2"]), row(&["o3"])]
    );
    // The largest amount is 30.
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount < \
             (SELECT o.amount FROM sss_orders o ORDER BY o.amount DESC LIMIT 1) ORDER BY k"
        )
        .await,
        vec![row(&["o1"]), row(&["o3"]), row(&["o4"]), row(&["o5"])]
    );
    // Twice o4's amount is 10.
    assert_eq!(
        rows(
            &srv,
            "SELECT k FROM sss_orders WHERE amount = \
             (SELECT o.amount * 2 FROM sss_orders o WHERE o.k = 'o4') ORDER BY k"
        )
        .await,
        vec![row(&["o1"])]
    );
}

/// HAVING filters the groups of the rows the scalar comparison keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_filters_groups_over_a_scalar_comparison() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // min is 5, so o4 drops: u1 sums 40, u2 sums 20, u3 sums 7.
    assert_eq!(
        rows(
            &srv,
            "SELECT cust_id, sum(amount) AS s FROM sss_orders \
             WHERE amount > (SELECT min(amount) FROM sss_orders) \
             GROUP BY cust_id HAVING sum(amount) > 15 ORDER BY cust_id"
        )
        .await,
        vec![row(&["u1", "40"]), row(&["u2", "20"])]
    );
}

/// A scalar subquery of more than one row fails with SQLSTATE `21000`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_of_many_rows_is_a_cardinality_violation() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    srv.expect_error(
        "SELECT k FROM sss_orders WHERE amount > (SELECT amount FROM sss_orders)",
        "SQLSTATE 21000",
    )
    .await;
}
