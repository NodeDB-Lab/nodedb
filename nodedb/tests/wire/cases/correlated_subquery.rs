// SPDX-License-Identifier: BUSL-1.1

//! Correlated scalar, IN and NOT IN subqueries in WHERE, and scalar
//! subqueries in the SELECT list.
//!
//! Each correlated subquery reads the outer row through an equality in its
//! WHERE clause. Every expected row is the PostgreSQL result.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The first column of every row of `sql`.
async fn keys(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

fn list(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// The SQLSTATE `sql` fails with.
async fn sqlstate(srv: &TestServer, sql: &str) -> String {
    let error = match srv.client.simple_query(sql).await {
        Ok(_) => panic!("{sql}: expected an error"),
        Err(error) => error,
    };
    let db = error
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: {error:?}"));
    db.code().code().to_string()
}

/// `cs_users (id, name)`, `cs_orders (k, cust_id, amount)` and
/// `cs_tags (t, user_id, tag)`.
async fn seed(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION cs_users (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION cs_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION cs_tags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO cs_users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO cs_users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO cs_users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO cs_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO cs_orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO cs_orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO cs_orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO cs_orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO cs_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO cs_tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
        ],
    )
    .await;
}

/// The largest order per customer is o2 (u1), o3 (u2) and o5 (u3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_in_and_not_in_over_a_correlated_aggregate() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sub = "(SELECT max(o2.amount) FROM cs_orders o2 WHERE o2.cust_id = o.cust_id)";
    let in_sql = format!("SELECT k FROM cs_orders o WHERE o.amount IN {sub} ORDER BY k");
    assert_eq!(
        keys(&srv, &in_sql).await,
        list(&["o2", "o3", "o5"]),
        "{in_sql}"
    );
    let not_in = format!("SELECT k FROM cs_orders o WHERE o.amount NOT IN {sub} ORDER BY k");
    assert_eq!(keys(&srv, &not_in).await, list(&["o1", "o4"]), "{not_in}");
}

/// u1's largest order is 30, u2's 20 and u3's 7, so only u1 passes 20.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_scalar_comparisons_on_either_side() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sub = "(SELECT max(o.amount) FROM cs_orders o WHERE o.cust_id = u.id)";
    let right = format!("SELECT u.id FROM cs_users u WHERE 20 < {sub} ORDER BY u.id");
    assert_eq!(keys(&srv, &right).await, list(&["u1"]), "{right}");
    let left = format!("SELECT u.id FROM cs_users u WHERE {sub} > 20 ORDER BY u.id");
    assert_eq!(keys(&srv, &left).await, list(&["u1"]), "{left}");

    // The average order is 14.4. An uncorrelated scalar on the left reads
    // it too.
    let uncorrelated = "SELECT k FROM cs_orders \
                        WHERE (SELECT avg(amount) FROM cs_orders) < amount ORDER BY k";
    assert_eq!(
        keys(&srv, uncorrelated).await,
        list(&["o2", "o3"]),
        "{uncorrelated}"
    );

    // Alias hiding: `cs_orders.cust_id` names the outer row, so each order
    // compares with its own customer's average (u1 20, u2 12.5, u3 7).
    let hidden = "SELECT k FROM cs_orders WHERE amount < \
                  (SELECT avg(amount) FROM cs_orders o2 WHERE o2.cust_id = cs_orders.cust_id) \
                  ORDER BY k";
    assert_eq!(keys(&srv, hidden).await, list(&["o1", "o4"]), "{hidden}");
}

/// u3 has no tag. A count over no rows is 0, never NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_count_over_no_rows_is_zero() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sub = "(SELECT count(*) FROM cs_tags t WHERE t.user_id = u.id)";
    let eq = format!("SELECT u.id FROM cs_users u WHERE 0 = {sub} ORDER BY u.id");
    assert_eq!(keys(&srv, &eq).await, list(&["u3"]), "{eq}");
    let in_sql = format!("SELECT u.id FROM cs_users u WHERE 0 IN {sub} ORDER BY u.id");
    assert_eq!(keys(&srv, &in_sql).await, list(&["u3"]), "{in_sql}");

    // HAVING drops u3's one-order group and the empty group alike: u1 and
    // u2 have two orders each.
    let having = "SELECT u.id FROM cs_users u WHERE 1 < \
                  (SELECT count(*) FROM cs_orders o WHERE o.cust_id = u.id HAVING count(*) > 1) \
                  ORDER BY u.id";
    assert_eq!(keys(&srv, having).await, list(&["u1", "u2"]), "{having}");
}

/// Each order compares with its own customer's computed values.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_correlated_in_and_not_in_over_rows() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // u1 gives 25 and 45, u2 35 and 20, u3 22: only o3's 20 is among them.
    let plus_15 = "SELECT k FROM cs_orders o WHERE o.amount IN \
                   (SELECT o2.amount + 15 AS v FROM cs_orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert_eq!(keys(&srv, plus_15).await, list(&["o3"]), "{plus_15}");
    // u1 gives 20 and 40, u2 30 and 15, u3 17: no order's amount.
    let plus_10 = "SELECT k FROM cs_orders o WHERE o.amount IN \
                   (SELECT o2.amount + 10 AS v FROM cs_orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert!(keys(&srv, plus_10).await.is_empty(), "{plus_10}");
    // Twice each amount is never an amount of the same customer.
    let doubled = "SELECT k FROM cs_orders o WHERE o.amount NOT IN \
                   (SELECT o2.amount * 2 AS v FROM cs_orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert_eq!(
        keys(&srv, doubled).await,
        list(&["o1", "o2", "o3", "o4", "o5"]),
        "{doubled}"
    );
}

/// The NULL rules of NOT IN apply within each outer row's group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_not_in_null_rules_per_group() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION cs_ntags (t TEXT PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH (engine='document_strict')",
            "INSERT INTO cs_ntags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO cs_ntags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
            "INSERT INTO cs_ntags (t, user_id, tag) VALUES ('t3', NULL, 'ann')",
            "INSERT INTO cs_ntags (t, user_id, tag) VALUES ('t4', 'u2', NULL)",
            "CREATE COLLECTION cs_norders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO cs_norders (k, cust_id, amount) VALUES ('o6', NULL, 99)",
        ],
    )
    .await;

    // u1's group lacks 'ann'. u2's group holds a NULL. u3 has no group,
    // and t3's NULL user belongs to none.
    let tags = "SELECT u.id FROM cs_users u WHERE u.name NOT IN \
                (SELECT t.tag FROM cs_ntags t WHERE t.user_id = u.id) ORDER BY u.id";
    assert_eq!(keys(&srv, tags).await, list(&["u1", "u3"]), "{tags}");

    // Each order is in its own customer's group. o6's NULL customer reads
    // an empty group, so NOT IN keeps it and IN drops it.
    let sub = "(SELECT o2.amount FROM cs_norders o2 WHERE o2.cust_id = o.cust_id)";
    let not_in = format!("SELECT k FROM cs_norders o WHERE o.amount NOT IN {sub} ORDER BY k");
    assert_eq!(keys(&srv, &not_in).await, list(&["o6"]), "{not_in}");
    let in_sql = format!("SELECT k FROM cs_norders o WHERE o.amount IN {sub} ORDER BY k");
    assert_eq!(
        keys(&srv, &in_sql).await,
        list(&["o1", "o2", "o3", "o4", "o5"]),
        "{in_sql}"
    );
}

/// A row scalar is checked per outer row: u3 has one order, u1 two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_row_scalar_cardinality_is_per_outer_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sub = "(SELECT o.amount FROM cs_orders o WHERE o.cust_id = u.id)";
    let one = format!("SELECT u.id FROM cs_users u WHERE u.id = 'u3' AND 5 < {sub} ORDER BY u.id");
    assert_eq!(keys(&srv, &one).await, list(&["u3"]), "{one}");
    let every = format!("SELECT u.id FROM cs_users u WHERE 5 < {sub} ORDER BY u.id");
    assert_eq!(sqlstate(&srv, &every).await, "21000", "{every}");

    // The first order by amount, descending, is 30 for u1, 20 for u2 and
    // 7 for u3.
    let first = "SELECT u.id FROM cs_users u WHERE 25 < \
                 (SELECT o.amount FROM cs_orders o WHERE o.cust_id = u.id \
                 ORDER BY o.amount DESC LIMIT 1) ORDER BY u.id";
    assert_eq!(keys(&srv, first).await, list(&["u1"]), "{first}");
}

/// The comparison drops rows before the outer GROUP BY: o1 (10 < 20) and
/// o4 (5 < 12.5) remain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_correlated_scalar_under_an_outer_group_by() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT o.cust_id, sum(o.amount) AS s FROM cs_orders o WHERE o.amount < \
               (SELECT avg(o2.amount) FROM cs_orders o2 WHERE o2.cust_id = o.cust_id) \
               GROUP BY o.cust_id ORDER BY o.cust_id";
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows, vec![list(&["u1", "10"]), list(&["u2", "5"])], "{sql}");
}

/// Every row of `sql`, each cell as text. NULL reads as an empty cell.
async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter().map(|row| list(row)).collect()
}

/// A scalar subquery in the SELECT list never makes the outer query an
/// aggregate: there is one row per user.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_keeps_every_outer_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT (SELECT count(*) FROM cs_orders) AS n FROM cs_users ORDER BY n";
    assert_eq!(keys(&srv, sql).await, list(&["5", "5", "5"]), "{sql}");
    // Two rows for every outer row is a cardinality error.
    let many = "SELECT (SELECT amount FROM cs_orders) AS a FROM cs_users";
    assert_eq!(sqlstate(&srv, many).await, "21000", "{many}");
}

/// A correlated SELECT-list scalar reads each user's own value. An empty
/// group reads NULL, and a count over it reads 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_correlated_select_list_scalar_per_outer_row() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let per_user = |value: &str| {
        format!(
            "SELECT u.id, (SELECT {value} WHERE t.user_id = u.id) AS v \
             FROM cs_users u ORDER BY u.id"
        )
    };
    let top = per_user("max(t.tag) FROM cs_tags t");
    let expected = table(&[&["u1", "gold"], &["u2", "silver"], &["u3", ""]]);
    assert_eq!(rows(&srv, &top).await, expected, "{top}");
    let tag = per_user("t.tag FROM cs_tags t");
    assert_eq!(rows(&srv, &tag).await, expected, "{tag}");
    let count = per_user("count(*) FROM cs_tags t");
    let expected = table(&[&["u1", "1"], &["u2", "1"], &["u3", "0"]]);
    assert_eq!(rows(&srv, &count).await, expected, "{count}");

    let largest = "SELECT u.id, (SELECT max(o.amount) FROM cs_orders o WHERE o.cust_id = u.id) \
                   AS m FROM cs_users u ORDER BY u.id";
    let expected = table(&[&["u1", "30"], &["u2", "20"], &["u3", "7"]]);
    assert_eq!(rows(&srv, largest).await, expected, "{largest}");

    // u1 has two orders. WHERE keeps only u3, whose one order is 7.
    let sub = "(SELECT o.amount FROM cs_orders o WHERE o.cust_id = u.id)";
    let kept = format!("SELECT u.id, {sub} AS a FROM cs_users u WHERE u.id = 'u3'");
    assert_eq!(rows(&srv, &kept).await, table(&[&["u3", "7"]]), "{kept}");
    let every = format!("SELECT u.id, {sub} AS a FROM cs_users u");
    assert_eq!(sqlstate(&srv, &every).await, "21000", "{every}");
}

/// The scalar inside a wider expression, sorted by its alias and by its
/// position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_inside_an_expression() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let select = "SELECT u.id, 1 + (SELECT max(o.amount) FROM cs_orders o \
                  WHERE o.cust_id = u.id) AS x FROM cs_users u";
    let ascending = format!("{select} ORDER BY x");
    let expected = table(&[&["u3", "8"], &["u2", "21"], &["u1", "31"]]);
    assert_eq!(rows(&srv, &ascending).await, expected, "{ascending}");
    let descending = format!("{select} ORDER BY 2 DESC");
    let expected = table(&[&["u1", "31"], &["u2", "21"], &["u3", "8"]]);
    assert_eq!(rows(&srv, &descending).await, expected, "{descending}");
}

/// Under GROUP BY the scalar evaluates once per group, after the aggregate,
/// and reads the grouped column. An ungrouped outer column is `42803`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_per_group() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let names = "SELECT o.cust_id, (SELECT u.name FROM cs_users u WHERE u.id = o.cust_id) \
                 AS name FROM cs_orders o GROUP BY o.cust_id ORDER BY o.cust_id";
    let expected = table(&[&["u1", "ann"], &["u2", "bob"], &["u3", "cy"]]);
    assert_eq!(rows(&srv, names).await, expected, "{names}");

    // u3 has no tag. The sort reads the scalar's alias, then the key.
    let tagged = "SELECT o.cust_id, sum(o.amount) AS s, \
                  (SELECT count(*) FROM cs_tags t WHERE t.user_id = o.cust_id) AS n \
                  FROM cs_orders o GROUP BY o.cust_id ORDER BY n, o.cust_id";
    let expected = table(&[&["u3", "7", "0"], &["u1", "40", "1"], &["u2", "25", "1"]]);
    assert_eq!(rows(&srv, tagged).await, expected, "{tagged}");

    let ungrouped = "SELECT o.cust_id, (SELECT u.name FROM cs_users u WHERE u.id = o.k) \
                     FROM cs_orders o GROUP BY o.cust_id";
    assert_eq!(sqlstate(&srv, ungrouped).await, "42803", "{ungrouped}");
}

/// An aggregate with no GROUP BY keeps its one row beside the scalar.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_beside_an_ungrouped_aggregate() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT count(*), (SELECT max(amount) FROM cs_orders) FROM cs_users";
    assert_eq!(rows(&srv, sql).await, table(&[&["3", "30"]]), "{sql}");
}

/// A SELECT with no FROM clause reads each scalar once. An empty subquery
/// reads NULL, and one of two or more rows is a cardinality error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_without_from() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let count = "SELECT (SELECT count(*) FROM cs_orders)";
    assert_eq!(rows(&srv, count).await, table(&[&["5"]]), "{count}");
    let plus = "SELECT (SELECT max(amount) FROM cs_orders) + 1 AS m";
    assert_eq!(rows(&srv, plus).await, table(&[&["31"]]), "{plus}");
    let empty = "SELECT (SELECT amount FROM cs_orders WHERE amount > 100) AS e";
    assert_eq!(rows(&srv, empty).await, table(&[&[""]]), "{empty}");
    let many = "SELECT (SELECT amount FROM cs_orders) AS a";
    assert_eq!(sqlstate(&srv, many).await, "21000", "{many}");
}

/// DISTINCT ON over the groups keeps the first group of each scalar value:
/// u3 has no tag, and u1 sorts before u2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_distinct_on_groups() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    let sql = "SELECT DISTINCT ON (s) o.cust_id, \
               (SELECT count(*) FROM cs_tags t WHERE t.user_id = o.cust_id) AS s \
               FROM cs_orders o GROUP BY o.cust_id ORDER BY s, o.cust_id";
    let expected = table(&[&["u3", "0"], &["u1", "1"]]);
    assert_eq!(rows(&srv, sql).await, expected, "{sql}");
}

/// A grouped timeseries query sorts by an aggregate its SELECT list does
/// not show: host b peaks at 5, host a at 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cs_select_list_scalar_sorts_timeseries_groups_by_a_hidden_aggregate() {
    let srv = TestServer::start().await;
    seed(&srv).await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION cs_metrics (ts BIGINT TIME_KEY, host TEXT, v BIGINT) \
             WITH (engine='timeseries')",
            "INSERT INTO cs_metrics (ts, host, v) VALUES (1700000000000, 'a', 1)",
            "INSERT INTO cs_metrics (ts, host, v) VALUES (1700000000001, 'a', 4)",
            "INSERT INTO cs_metrics (ts, host, v) VALUES (1700000000002, 'b', 3)",
            "INSERT INTO cs_metrics (ts, host, v) VALUES (1700000000003, 'b', 5)",
        ],
    )
    .await;

    let sql = "SELECT host, (SELECT count(*) FROM cs_users) AS n FROM cs_metrics \
               GROUP BY host ORDER BY max(v) DESC";
    assert_eq!(
        rows(&srv, sql).await,
        table(&[&["b", "3"], &["a", "3"]]),
        "{sql}"
    );
}
