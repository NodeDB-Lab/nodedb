// SPDX-License-Identifier: BUSL-1.1

//! LATERAL joins inside larger FROM clauses and SELECT bodies.
//!
//! Covers aggregates over joined rows, `LEFT JOIN LATERAL ... ON`, RIGHT
//! and FULL LATERAL, a LATERAL followed by another join, a WHERE subquery,
//! `DISTINCT ON`, a sequence accessor in the outer SELECT list, and
//! `DISTINCT x.*`.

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

/// `ljs_users (id, name)`, `ljs_orders (k, cust_id, amount)` and
/// `ljs_tags (user_id, tag)`.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION ljs_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION ljs_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION ljs_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO ljs_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO ljs_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO ljs_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO ljs_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO ljs_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
        ],
    )
    .await;
}

const TOP_2: &str = "LATERAL (SELECT o.amount FROM ljs_orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregates_group_the_joined_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let having = format!(
        "SELECT u.id, sum(x.amount) AS s FROM ljs_users u, {TOP_2} \
         GROUP BY u.id HAVING sum(x.amount) > 10 ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &having).await,
        vec![row(&["u1", "40"]), row(&["u2", "25"])]
    );

    let expression_key = format!(
        "SELECT x.amount % 2 AS parity, count(*) AS n FROM ljs_users u JOIN {TOP_2} ON true \
         GROUP BY x.amount % 2 ORDER BY parity"
    );
    assert_eq!(
        rows(&srv, &expression_key).await,
        vec![row(&["0", "3"]), row(&["1", "2"])]
    );
    // ORDER BY an aggregate alias, a position, or an aggregate call sorts
    // the group rows, over a LATERAL and over a plain join.
    for from in [
        format!("FROM ljs_users u, {TOP_2}"),
        "FROM ljs_users u JOIN ljs_orders x ON x.cust_id = u.id".to_string(),
    ] {
        for order_by in ["n", "2", "count(*)"] {
            let sql = format!(
                "SELECT x.amount % 2 AS parity, count(*) AS n {from} \
                 GROUP BY x.amount % 2 ORDER BY {order_by} DESC"
            );
            assert_eq!(
                rows(&srv, &sql).await,
                vec![row(&["0", "3"]), row(&["1", "2"])],
                "{sql}"
            );
        }
        let by_position = format!(
            "SELECT x.amount % 2 AS parity, count(*) AS n {from} \
             GROUP BY x.amount % 2 ORDER BY 1 DESC"
        );
        assert_eq!(
            rows(&srv, &by_position).await,
            vec![row(&["1", "2"]), row(&["0", "3"])],
            "{by_position}"
        );
    }

    // GROUP BY the output alias and by position name the same key.
    for group_by in ["parity", "1"] {
        let sql = format!(
            "SELECT x.amount % 2 AS parity, count(*) AS n FROM ljs_users u, {TOP_2} \
             GROUP BY {group_by} ORDER BY parity"
        );
        assert_eq!(
            rows(&srv, &sql).await,
            vec![row(&["0", "3"]), row(&["1", "2"])],
            "{sql}"
        );
    }
    let joined_expression = "SELECT o.amount % 2 AS parity, count(*) AS n FROM ljs_users u \
                             JOIN ljs_orders o ON o.cust_id = u.id GROUP BY o.amount % 2 \
                             ORDER BY parity";
    assert_eq!(
        rows(&srv, joined_expression).await,
        vec![row(&["0", "3"]), row(&["1", "2"])]
    );

    // A plain join groups its merged rows the same way.
    let joined = "SELECT u.id, count(*) AS n FROM ljs_users u JOIN ljs_orders o \
                  ON o.cust_id = u.id GROUP BY u.id HAVING count(*) > 1 ORDER BY u.id";
    assert_eq!(
        rows(&srv, joined).await,
        vec![row(&["u1", "2"]), row(&["u2", "2"])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_left_lateral_on_predicate_keeps_unmatched_outer_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let top_k = format!(
        "SELECT u.id, x.amount FROM ljs_users u LEFT JOIN {TOP_2} ON x.amount > 9 \
         ORDER BY u.id, x.amount"
    );
    assert_eq!(
        rows(&srv, &top_k).await,
        vec![
            row(&["u1", "10"]),
            row(&["u1", "30"]),
            row(&["u2", "20"]),
            row(&["u3", ""]),
        ]
    );

    // The hash-join shape tests the predicate per joined pair.
    let hash = "SELECT u.id, x.amount FROM ljs_users u LEFT JOIN LATERAL (SELECT o.amount \
                FROM ljs_orders o WHERE o.cust_id = u.id) x ON x.amount > 25 ORDER BY u.id";
    assert_eq!(
        rows(&srv, hash).await,
        vec![row(&["u1", "30"]), row(&["u2", ""]), row(&["u3", ""])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn right_and_full_lateral_follow_postgres() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // A subquery that reads no left relation joins as a derived table.
    let right = "SELECT u.id, x.tag FROM ljs_users u RIGHT JOIN LATERAL (SELECT t.user_id, \
                 t.tag FROM ljs_tags t) x ON x.user_id = u.id ORDER BY x.tag";
    assert_eq!(
        rows(&srv, right).await,
        vec![row(&["u1", "gold"]), row(&["u2", "silver"])]
    );

    let full = "SELECT u.id, x.tag FROM ljs_users u FULL JOIN LATERAL (SELECT t.user_id, \
                t.tag FROM ljs_tags t) x ON x.user_id = u.id ORDER BY u.id";
    assert_eq!(
        rows(&srv, full).await,
        vec![
            row(&["u1", "gold"]),
            row(&["u2", "silver"]),
            row(&["u3", ""])
        ]
    );

    // A LATERAL reference under RIGHT or FULL is SQLSTATE 42P10, qualified
    // or bare, with PostgreSQL's message and detail.
    for kind in ["RIGHT", "FULL", "FULL OUTER"] {
        for reference in ["u.id", "name"] {
            let sql = format!(
                "SELECT u.id FROM ljs_users u {kind} JOIN LATERAL (SELECT o.amount FROM \
                 ljs_orders o WHERE o.cust_id = {reference}) x ON true"
            );
            let error = match srv.client.simple_query(&sql).await {
                Ok(_) => panic!("{sql}: expected a refusal"),
                Err(error) => error,
            };
            let db = error
                .as_db_error()
                .unwrap_or_else(|| panic!("{sql}: {error:?}"));
            assert_eq!(db.code().code(), "42P10", "{sql}");
            assert_eq!(
                db.message(),
                "invalid reference to FROM-clause entry for table \"u\"",
                "{sql}"
            );
            assert_eq!(
                db.detail(),
                Some("The combined JOIN type must be INNER or LEFT for a LATERAL reference."),
                "{sql}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lateral_feeds_a_later_join_and_a_where_subquery() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let later_join = "SELECT u.id, x.amount, g.tag FROM ljs_users u JOIN LATERAL (SELECT \
                      o.amount FROM ljs_orders o WHERE o.cust_id = u.id ORDER BY o.amount \
                      DESC LIMIT 1) x ON true JOIN ljs_tags g ON g.user_id = u.id ORDER BY u.id";
    assert_eq!(
        rows(&srv, later_join).await,
        vec![row(&["u1", "30", "gold"]), row(&["u2", "20", "silver"])]
    );

    let comma = format!(
        "SELECT u.id, x.amount FROM ljs_users u, {TOP_2} \
         WHERE u.id IN (SELECT g.user_id FROM ljs_tags g) AND x.amount > 15 ORDER BY u.id"
    );
    assert_eq!(
        rows(&srv, &comma).await,
        vec![row(&["u1", "30"]), row(&["u2", "20"])]
    );

    let joined = format!(
        "SELECT u.id FROM ljs_users u JOIN {TOP_2} ON true \
         WHERE NOT EXISTS (SELECT 1 FROM ljs_tags g WHERE g.user_id = u.id)"
    );
    assert_eq!(rows(&srv, &joined).await, vec![row(&["u3"])]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_on_keeps_each_groups_first_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let lateral = format!(
        "SELECT DISTINCT ON (u.id) u.id, x.amount FROM ljs_users u, {TOP_2} \
         ORDER BY u.id, x.amount"
    );
    assert_eq!(
        rows(&srv, &lateral).await,
        vec![row(&["u1", "10"]), row(&["u2", "5"]), row(&["u3", "7"])]
    );

    let joined = "SELECT DISTINCT ON (u.id) u.id, o.amount FROM ljs_users u JOIN ljs_orders o \
                  ON o.cust_id = u.id ORDER BY u.id, o.amount DESC";
    assert_eq!(
        rows(&srv, joined).await,
        vec![row(&["u1", "30"]), row(&["u2", "20"]), row(&["u3", "7"])]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_outer_select_list_reads_the_lateral_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(&srv, &["CREATE SEQUENCE ljs_seq START 1 INCREMENT 1"]).await;

    let sequence = "SELECT nextval('ljs_seq') + x.amount AS n FROM ljs_users u, \
                    LATERAL (SELECT o.amount FROM ljs_orders o WHERE o.cust_id = u.id \
                    ORDER BY o.amount DESC LIMIT 1) x WHERE u.id = 'u2'";
    assert_eq!(rows(&srv, sequence).await, vec![row(&["21"])]);

    // `DISTINCT x.*` compares the lateral relation's columns only.
    let distinct_star = "SELECT DISTINCT x.* FROM ljs_users u, LATERAL (SELECT o.amount * 0 \
                         AS zero FROM ljs_orders o WHERE o.cust_id = u.id ORDER BY o.amount \
                         DESC LIMIT 1) x";
    assert_eq!(rows(&srv, distinct_star).await, vec![row(&["0"])]);
}

/// `ORDER BY <position>` sorts by the SELECT item at that position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_positional_order_by_sorts_by_its_item() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // A single-table aggregate.
    let single = "SELECT amount % 2 AS parity, count(*) AS n FROM ljs_orders \
                  GROUP BY amount % 2 ORDER BY 2 DESC";
    assert_eq!(
        rows(&srv, single).await,
        vec![row(&["0", "3"]), row(&["1", "2"])]
    );

    // A plain-join aggregate.
    let joined = "SELECT u.id, sum(o.amount) AS s FROM ljs_users u JOIN ljs_orders o \
                  ON o.cust_id = u.id GROUP BY u.id ORDER BY 2";
    assert_eq!(
        rows(&srv, joined).await,
        vec![row(&["u3", "7"]), row(&["u2", "25"]), row(&["u1", "40"])]
    );

    // A LATERAL with no aggregate, and a single-table scan.
    let lateral =
        format!("SELECT u.id, x.amount FROM ljs_users u, {TOP_2} ORDER BY 2 DESC LIMIT 2");
    assert_eq!(
        rows(&srv, &lateral).await,
        vec![row(&["u1", "30"]), row(&["u2", "20"])]
    );
    let scan = "SELECT k, amount FROM ljs_orders ORDER BY 2 LIMIT 2";
    assert_eq!(
        rows(&srv, scan).await,
        vec![row(&["o4", "5"]), row(&["o5", "7"])]
    );

    // A position past the SELECT list is refused.
    assert!(
        srv.query_rows("SELECT k FROM ljs_orders ORDER BY 3")
            .await
            .is_err()
    );
}
