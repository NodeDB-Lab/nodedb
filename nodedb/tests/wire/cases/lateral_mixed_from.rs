// SPDX-License-Identifier: BUSL-1.1

//! LATERAL inside a FROM clause that mixes comma items and explicit joins.
//!
//! Covers a comma LATERAL beside a JOIN, a LATERAL correlated to a second
//! outer relation, a join after a comma LATERAL, the references PostgreSQL
//! refuses inside a comma item, and a RIGHT JOIN inside a comma item.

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

/// The SQLSTATE and message `sql` fails with.
async fn refusal(srv: &TestServer, sql: &str) -> (String, String) {
    let error = match srv.client.simple_query(sql).await {
        Ok(_) => panic!("{sql}: expected a refusal"),
        Err(error) => error,
    };
    let db = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: {error:?}"));
    (db.code().code().to_string(), db.message().to_string())
}

/// The SQLSTATE `sql` fails with.
async fn sqlstate(srv: &TestServer, sql: &str) -> String {
    refusal(srv, sql).await.0
}

/// `lmf_users (id, name)`, `lmf_orders (k, cust_id, amount)` and
/// `lmf_tags (t, user_id, tag)`.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION lmf_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION lmf_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION lmf_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO lmf_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO lmf_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO lmf_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO lmf_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO lmf_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO lmf_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
        ],
    )
    .await;
}

const TOP_2: &str = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";
const TOP_1: &str = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 1) x";

/// `head` followed by `lateral` in both spellings: a comma item, and
/// `JOIN ... ON true`.
fn both_spellings(head: &str, lateral: &str, tail: &str) -> [String; 2] {
    [
        format!("{head}, {lateral} {tail}"),
        format!("{head} JOIN {lateral} ON true {tail}"),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lateral_after_a_join_reads_every_outer_relation() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    let head = "SELECT u.id, g.tag, x.amount FROM lmf_users u \
                JOIN lmf_tags g ON g.user_id = u.id";
    let four = vec![
        row(&["u1", "gold", "10"]),
        row(&["u1", "gold", "30"]),
        row(&["u2", "silver", "5"]),
        row(&["u2", "silver", "20"]),
    ];

    for sql in both_spellings(head, TOP_2, "ORDER BY u.id, x.amount") {
        assert_eq!(rows(&srv, &sql).await, four, "{sql}");
    }

    // The correlation reads the second relation of the join.
    let by_tag = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id \
                  ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, by_tag, "ORDER BY u.id") {
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["u1", "gold", "30"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }

    // A non-equality correlation takes the loop shape.
    let greater = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id > u.id \
                   ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, greater, "ORDER BY u.id") {
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["u1", "gold", "20"]), row(&["u2", "silver", "7"])],
            "{sql}"
        );
    }

    // An equality correlation with no LIMIT takes the hash join shape.
    let every = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id) x";
    for sql in both_spellings(head, every, "ORDER BY u.id, x.amount") {
        assert_eq!(rows(&srv, &sql).await, four, "{sql}");
    }

    // The inner ORDER BY reads the second outer relation: gold users take
    // their smallest order, silver users their largest.
    let ranked = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = u.id \
                  ORDER BY CASE WHEN g.tag = 'gold' THEN o.amount ELSE -o.amount END \
                  LIMIT 1) x";
    for sql in both_spellings(head, ranked, "ORDER BY u.id") {
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["u1", "gold", "10"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lateral_after_a_left_join_reads_null_extended_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    let head = "SELECT u.id, g.tag, x.amount FROM lmf_users u \
                LEFT JOIN lmf_tags g ON g.user_id = u.id";

    for sql in both_spellings(head, TOP_2, "ORDER BY u.id, x.amount") {
        assert_eq!(
            rows(&srv, &sql).await,
            vec![
                row(&["u1", "gold", "10"]),
                row(&["u1", "gold", "30"]),
                row(&["u2", "silver", "5"]),
                row(&["u2", "silver", "20"]),
                row(&["u3", "", "7"]),
            ],
            "{sql}"
        );
    }

    // u3's tag row is NULL, so its correlation key matches no inner row. A
    // comma LATERAL is a cross join and drops the row.
    let by_tag = "LATERAL (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id \
                  ORDER BY o.amount DESC LIMIT 1) x";
    for sql in both_spellings(head, by_tag, "ORDER BY u.id") {
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["u1", "gold", "30"]), row(&["u2", "silver", "20"])],
            "{sql}"
        );
    }
    // A LEFT LATERAL keeps it, null-extended.
    let left = format!("{head} LEFT JOIN {by_tag} ON true ORDER BY u.id");
    assert_eq!(
        rows(&srv, &left).await,
        vec![
            row(&["u1", "gold", "30"]),
            row(&["u2", "silver", "20"]),
            row(&["u3", "", ""]),
        ],
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_after_a_lateral_reads_the_lateral_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    let inner_rows = vec![
        row(&["u2", "20", "o2"]),
        row(&["u3", "7", "o1"]),
        row(&["u3", "7", "o2"]),
        row(&["u3", "7", "o3"]),
    ];

    // `TOP_1 JOIN lmf_orders c` is one comma item, and its ON reads only
    // `x` and `c`.
    for sql in [
        format!(
            "SELECT u.id, x.amount, c.k FROM lmf_users u, {TOP_1} \
             JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
        ),
        format!(
            "SELECT u.id, x.amount, c.k FROM lmf_users u JOIN {TOP_1} ON true \
             JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
        ),
    ] {
        assert_eq!(rows(&srv, &sql).await, inner_rows, "{sql}");
    }

    let left = format!(
        "SELECT u.id, x.amount, c.k FROM lmf_users u, {TOP_1} \
         LEFT JOIN lmf_orders c ON c.amount > x.amount ORDER BY u.id, c.k"
    );
    let mut left_rows = vec![row(&["u1", "30", ""])];
    left_rows.extend(inner_rows);
    assert_eq!(rows(&srv, &left).await, left_rows, "{left}");

    // An equality and a non-equality in one ON clause.
    let mixed = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u JOIN {TOP_1} ON true \
         JOIN lmf_tags g ON g.user_id = u.id AND x.amount > 25 ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &mixed).await,
        vec![row(&["u1", "30", "gold"])],
        "{mixed}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_comma_item_reads_only_its_own_scope() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // An ON clause inside a comma item reads `u` of another item: 42P01.
    let foreign_on = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u, {TOP_1} \
         JOIN lmf_tags g ON g.user_id = u.id AND x.amount > 25"
    );
    assert_eq!(
        refusal(&srv, &foreign_on).await,
        (
            "42P01".to_string(),
            "invalid reference to FROM-clause entry for table \"u\"".to_string()
        ),
        "{foreign_on}"
    );

    // A bare ON column that only `u`, outside the item, has: 42703.
    let bare_on = format!(
        "SELECT u.id, x.amount, g.tag FROM lmf_users u, {TOP_1} \
         JOIN lmf_tags g ON g.user_id = x.amount AND name = 'ann'"
    );
    assert_eq!(
        refusal(&srv, &bare_on).await,
        (
            "42703".to_string(),
            "column \"name\" does not exist".to_string()
        ),
        "{bare_on}"
    );

    // A LATERAL reads a later comma item: 42P01.
    let later = "SELECT u.id FROM lmf_users u, LATERAL (SELECT o.amount FROM lmf_orders o \
                 WHERE o.cust_id = g.user_id LIMIT 1) x, lmf_tags g";
    assert_eq!(
        refusal(&srv, later).await,
        (
            "42P01".to_string(),
            "invalid reference to FROM-clause entry for table \"g\"".to_string()
        ),
        "{later}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_right_join_inside_a_comma_item_joins_as_one_relation() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // `lmf_tags g RIGHT JOIN lmf_users w` keeps every `w` row. The comma
    // crosses the whole item with each outer row.
    let sql = format!(
        "SELECT u.id, x.amount, w.id, g.tag FROM lmf_users u, {TOP_1}, \
         lmf_tags g RIGHT JOIN lmf_users w ON w.id = g.user_id \
         WHERE u.id = 'u1' ORDER BY w.id"
    );
    assert_eq!(
        rows(&srv, &sql).await,
        vec![
            row(&["u1", "30", "u1", "gold"]),
            row(&["u1", "30", "u2", "silver"]),
            row(&["u1", "30", "u3", ""]),
        ],
        "{sql}"
    );

    // A LATERAL inside the item reads an earlier comma item. The item plans
    // as one nested join that no outer row drives: 0A000.
    let outside = format!("SELECT u.id FROM lmf_users u, {TOP_1} RIGHT JOIN lmf_tags g ON true");
    assert_eq!(sqlstate(&srv, &outside).await, "0A000", "{outside}");

    // The right side of a RIGHT join reads its left side: 42P10, as in
    // PostgreSQL.
    let right_side = "SELECT u.id FROM lmf_users u, lmf_tags g RIGHT JOIN LATERAL \
                      (SELECT o.amount FROM lmf_orders o WHERE o.cust_id = g.user_id) x ON true";
    assert_eq!(sqlstate(&srv, right_side).await, "42P10", "{right_side}");
}
