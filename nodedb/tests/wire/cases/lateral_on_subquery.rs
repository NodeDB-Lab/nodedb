// SPDX-License-Identifier: BUSL-1.1

//! A subquery in the ON clause of a JOIN LATERAL.
//!
//! Covers IN, NOT IN, EXISTS, NOT EXISTS and scalar subqueries under INNER
//! and LEFT LATERAL, the hash-shaped LATERAL, CROSS JOIN LATERAL, the
//! cardinality error of a multi-row scalar, and a read policy on the
//! subquery's collection.

use crate::harness::TestServer;

pub(super) async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

pub(super) async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

pub(super) fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

pub(super) fn table(cells: &[[&str; 2]]) -> Vec<Vec<String>> {
    cells.iter().map(|cells| row(cells.as_slice())).collect()
}

/// The SQLSTATE `sql` fails with.
pub(super) async fn sqlstate(srv: &TestServer, sql: &str) -> String {
    let error = match srv.client.simple_query(sql).await {
        Ok(_) => panic!("{sql}: expected a refusal"),
        Err(error) => error,
    };
    let db = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: {error:?}"));
    db.code().code().to_string()
}

/// `los_users (id, name)`, `los_orders (k, cust_id, amount)`,
/// `los_tags (t, user_id, tag)` and `los_vals (k, v)`, where `los_vals`
/// holds a NULL.
pub(super) async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION los_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION los_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION los_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION los_vals (k TEXT PRIMARY KEY, v INT) \
             WITH (engine='document_strict')",
            "INSERT INTO los_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO los_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO los_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO los_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO los_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO los_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO los_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO los_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO los_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO los_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
            "INSERT INTO los_vals (k, v) VALUES ('v1', 30)",
            "INSERT INTO los_vals (k, v) VALUES ('v2', NULL)",
        ],
    )
    .await;
}

/// Each user's two largest orders: u1 has 30 and 10, u2 has 20 and 5, and
/// u3 has 7.
pub(super) const TOP_2: &str = "LATERAL (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";
/// Every order of each user. No LIMIT, so an INNER join takes the hash shape.
pub(super) const EVERY: &str =
    "LATERAL (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.id) x";
/// The order amounts above 15: 30 and 20.
const IN_BIG: &str = "x.amount IN (SELECT o.amount FROM los_orders o WHERE o.amount > 15)";
const HAS_TAG: &str = "EXISTS (SELECT 1 FROM los_tags g WHERE g.user_id = u.id)";

/// `SELECT u.id, x.amount` over `join` of `lateral` on `on`, in user and
/// amount order.
pub(super) fn select(join: &str, lateral: &str, on: &str) -> String {
    format!(
        "SELECT u.id, x.amount FROM los_users u {join} {lateral} ON {on} \
         ORDER BY u.id, x.amount"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_in_subquery_filters_the_lateral_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let inner = select("JOIN", TOP_2, IN_BIG);
    assert_eq!(
        rows(&srv, &inner).await,
        table(&[["u1", "30"], ["u2", "20"]]),
        "{inner}"
    );

    // u3's one order is 7, so its outer row is null-extended.
    let left = select("LEFT JOIN", TOP_2, IN_BIG);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "30"], ["u2", "20"], ["u3", ""]]),
        "{left}"
    );

    // A plain conjunct beside the subquery: u1's 30 fails `x.amount < 25`.
    let mixed = select("LEFT JOIN", TOP_2, &format!("x.amount < 25 AND {IN_BIG}"));
    assert_eq!(
        rows(&srv, &mixed).await,
        table(&[["u1", ""], ["u2", "20"], ["u3", ""]]),
        "{mixed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_not_in_subquery_keeps_unmatched_rows_and_a_null_rejects_every_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let not_in = "x.amount NOT IN (SELECT o.amount FROM los_orders o WHERE o.amount > 15)";
    let left = select("LEFT JOIN", TOP_2, not_in);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "10"], ["u2", "5"], ["u3", "7"]]),
        "{left}"
    );
    let inner = select("JOIN", TOP_2, not_in);
    assert_eq!(
        rows(&srv, &inner).await,
        table(&[["u1", "10"], ["u2", "5"], ["u3", "7"]]),
        "{inner}"
    );

    // `los_vals` holds 30 and NULL. `x NOT IN (30, NULL)` is never true, so
    // no merged row passes and every outer row is null-extended.
    let with_null = "x.amount NOT IN (SELECT v.v FROM los_vals v)";
    let left = select("LEFT JOIN", TOP_2, with_null);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", ""], ["u2", ""], ["u3", ""]]),
        "{left}"
    );
    let inner = select("JOIN", TOP_2, with_null);
    assert!(rows(&srv, &inner).await.is_empty(), "{inner}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scalar_subquery_compares_each_lateral_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // The largest amount is 30.
    let below_max = "x.amount < (SELECT max(o.amount) FROM los_orders o)";
    let inner = select("JOIN", TOP_2, below_max);
    assert_eq!(
        rows(&srv, &inner).await,
        table(&[["u1", "10"], ["u2", "5"], ["u2", "20"], ["u3", "7"]]),
        "{inner}"
    );

    // o5's amount is 7. u3's one order is not above it.
    let above_o5 = "x.amount > (SELECT o.amount FROM los_orders o WHERE o.k = 'o5')";
    let left = select("LEFT JOIN", TOP_2, above_o5);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "10"], ["u1", "30"], ["u2", "20"], ["u3", ""]]),
        "{left}"
    );

    // A scalar subquery of zero rows is NULL, so no comparison is true.
    let empty = "x.amount > (SELECT o.amount FROM los_orders o WHERE o.k = 'none')";
    let left = select("LEFT JOIN", TOP_2, empty);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", ""], ["u2", ""], ["u3", ""]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_row_scalar_subquery_is_a_cardinality_violation() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let every_amount = "x.amount < (SELECT o.amount FROM los_orders o)";
    for join in ["JOIN", "LEFT JOIN"] {
        let sql = select(join, TOP_2, every_amount);
        assert_eq!(sqlstate(&srv, &sql).await, "21000", "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exists_subquery_correlates_to_the_outer_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    let tagged = [["u1", "10"], ["u1", "30"], ["u2", "5"], ["u2", "20"]];

    let inner = select("JOIN", TOP_2, HAS_TAG);
    assert_eq!(rows(&srv, &inner).await, table(&tagged), "{inner}");

    let left = select("LEFT JOIN", TOP_2, HAS_TAG);
    let mut expected = table(&tagged);
    expected.push(row(&["u3", ""]));
    assert_eq!(rows(&srv, &left).await, expected, "{left}");

    // u3 has no tag, so only its rows pass NOT EXISTS.
    let untagged = format!("NOT {HAS_TAG}");
    let left = select("LEFT JOIN", TOP_2, &untagged);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", ""], ["u2", ""], ["u3", "7"]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hash_shaped_lateral_tests_its_on_subquery() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let inner = select("JOIN", EVERY, IN_BIG);
    assert_eq!(
        rows(&srv, &inner).await,
        table(&[["u1", "30"], ["u2", "20"]]),
        "{inner}"
    );
    let left = select("LEFT JOIN", EVERY, IN_BIG);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "30"], ["u2", "20"], ["u3", ""]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_join_lateral_keeps_every_lateral_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = format!(
        "SELECT u.id, x.amount FROM los_users u CROSS JOIN {TOP_2} ORDER BY u.id, x.amount"
    );
    assert_eq!(
        rows(&srv, &sql).await,
        table(&[
            ["u1", "10"],
            ["u1", "30"],
            ["u2", "5"],
            ["u2", "20"],
            ["u3", "7"]
        ]),
        "{sql}"
    );
}

const READER: &str = "los_reader";
const PASSWORD: &str = "los-secret-42";

/// Run `sql` as `READER` and return each row's cells joined by `|`.
async fn rows_as_reader(srv: &TestServer, sql: &str) -> Vec<String> {
    let (client, handle) = srv
        .connect_as(READER, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {READER}: {e}"));
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{READER} runs {sql}: {e}"));
    let mut out = Vec::new();
    for message in messages {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
            let cells: Vec<&str> = (0..row.len()).map(|i| row.get(i).unwrap_or("")).collect();
            out.push(cells.join("|"));
        }
    }
    drop(client);
    handle.abort();
    out
}

/// A read policy on `los_orders` hides every order of 25 or more from the
/// reader. The LATERAL reads `los_tags`, so only the ON subquery reads
/// `los_orders`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_policy_filters_the_on_subquery_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE USER los_reader PASSWORD 'los-secret-42'",
            "GRANT ROLE readwrite TO los_reader",
            "CREATE RLS POLICY los_orders_small ON los_orders FOR READ USING (amount < 25)",
        ],
    )
    .await;

    let first_tag = "LATERAL (SELECT g.tag FROM los_tags g WHERE g.user_id = u.id \
                     ORDER BY g.tag LIMIT 1) x";
    let big_order = "EXISTS (SELECT 1 FROM los_orders o WHERE o.cust_id = u.id AND o.amount > 15)";
    let left = format!(
        "SELECT u.id, x.tag FROM los_users u LEFT JOIN {first_tag} ON {big_order} ORDER BY u.id"
    );
    let inner = format!(
        "SELECT u.id, x.tag FROM los_users u JOIN {first_tag} ON {big_order} ORDER BY u.id"
    );

    // The superuser reads every order: u1 has 30 and u2 has 20.
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "gold"], ["u2", "silver"], ["u3", ""]]),
        "{left}"
    );
    // The reader sees no order of u1 above 15, so u1 is null-extended.
    assert_eq!(
        rows_as_reader(&srv, &left).await,
        vec!["u1|", "u2|silver", "u3|"],
        "{left}"
    );
    assert_eq!(
        rows_as_reader(&srv, &inner).await,
        vec!["u2|silver"],
        "{inner}"
    );

    // The policy filters an IN subquery the same way: the reader sees 20 as
    // the only amount above 15, and the LATERAL hides u1's 30 too.
    let sql = select("LEFT JOIN", TOP_2, IN_BIG);
    assert_eq!(
        rows_as_reader(&srv, &sql).await,
        vec!["u1|", "u2|20", "u3|"],
        "{sql}"
    );
}
