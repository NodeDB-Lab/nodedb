// SPDX-License-Identifier: BUSL-1.1

//! Wire regression coverage for issue #588:
//! `IN (SELECT ...)` and `EXISTS (SELECT ...)` in the `SELECT` list, including
//! FROM-less queries, correlated and uncorrelated subqueries, 3-valued `NULL`
//! semantics for `NOT IN`, empty subqueries, `SELECT *` / multi-column `EXISTS`,
//! compound expressions, grouped queries, and `42703` on unknown inner columns.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn exec_ok(srv: &TestServer, sql: &str) {
    srv.exec(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {e}\nquery: {sql}"));
}

async fn query_cells(srv: &TestServer, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("query failed: {e:?}\nquery: {sql}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| {
                        row.get(i).map(|s| match s {
                            "t" => "true".to_string(),
                            "f" => "false".to_string(),
                            other => other.to_string(),
                        })
                    })
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[tokio::test]
async fn select_list_in_and_exists_fromless_and_uncorrelated() {
    let srv = TestServer::start().await;
    exec_ok(
        &srv,
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT, v INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE TABLE empty_t (id INT PRIMARY KEY) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO items (id, grp, v) VALUES (1, 10, 100), (2, 20, 200), (3, 10, NULL)",
    )
    .await;

    // FROM-less IN / NOT IN / EXISTS / NOT EXISTS
    let rows = query_cells(
        &srv,
        "SELECT 1 IN (SELECT id FROM items), \
                99 IN (SELECT id FROM items), \
                1 NOT IN (SELECT id FROM items), \
                99 NOT IN (SELECT id FROM items), \
                EXISTS (SELECT 1 FROM items), \
                NOT EXISTS (SELECT 1 FROM items), \
                EXISTS (SELECT 1 FROM empty_t), \
                NOT EXISTS (SELECT 1 FROM empty_t)",
    )
    .await;
    assert_eq!(
        rows,
        vec![vec![
            s("true"),
            s("false"),
            s("false"),
            s("true"),
            s("true"),
            s("false"),
            s("false"),
            s("true"),
        ]]
    );

    // Uncorrelated IN / NOT IN / EXISTS / NOT EXISTS over a table
    let rows = query_cells(
        &srv,
        "SELECT id, \
                id IN (SELECT id FROM items WHERE grp = 10) AS in_g10, \
                id NOT IN (SELECT id FROM items WHERE grp = 10) AS not_in_g10, \
                EXISTS (SELECT 1 FROM items WHERE grp = 20) AS has_g20, \
                NOT EXISTS (SELECT 1 FROM empty_t) AS no_empty \
         FROM items ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![s("1"), s("true"), s("false"), s("true"), s("true")],
            vec![s("2"), s("false"), s("true"), s("true"), s("true")],
            vec![s("3"), s("true"), s("false"), s("true"), s("true")],
        ]
    );
}

#[tokio::test]
async fn select_list_in_and_exists_correlated() {
    let srv = TestServer::start().await;
    exec_ok(
        &srv,
        "CREATE TABLE parents (id INT PRIMARY KEY, tag INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE TABLE children (id INT PRIMARY KEY, pid INT, code INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO parents (id, tag) VALUES (1, 10), (2, 20), (3, 30)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO children (id, pid, code) VALUES (1, 1, 10), (2, 1, 99), (3, 2, 50)",
    )
    .await;

    let rows = query_cells(
        &srv,
        "SELECT p.id, \
                p.tag IN (SELECT c.code FROM children c WHERE c.pid = p.id) AS tag_in, \
                p.tag NOT IN (SELECT c.code FROM children c WHERE c.pid = p.id) AS tag_not_in, \
                EXISTS (SELECT 1 FROM children c WHERE c.pid = p.id) AS has_child, \
                NOT EXISTS (SELECT 1 FROM children c WHERE c.pid = p.id) AS no_child \
         FROM parents p ORDER BY p.id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![s("1"), s("true"), s("false"), s("true"), s("false")],
            vec![s("2"), s("false"), s("true"), s("true"), s("false")],
            vec![s("3"), s("false"), s("true"), s("false"), s("true")],
        ]
    );
}

#[tokio::test]
async fn select_list_not_in_three_valued_null_and_empty_subquery() {
    let srv = TestServer::start().await;
    exec_ok(
        &srv,
        "CREATE TABLE lhs (id INT PRIMARY KEY, v INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE TABLE rhs_with_null (id INT PRIMARY KEY, v INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE TABLE rhs_empty (id INT PRIMARY KEY, v INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(&srv, "INSERT INTO lhs (id, v) VALUES (1, 10), (2, NULL)").await;
    exec_ok(
        &srv,
        "INSERT INTO rhs_with_null (id, v) VALUES (1, 10), (2, NULL)",
    )
    .await;

    let rows = query_cells(
        &srv,
        "SELECT id, \
                v IN (SELECT v FROM rhs_with_null) AS in_null, \
                v NOT IN (SELECT v FROM rhs_with_null) AS not_in_null, \
                v IN (SELECT v FROM rhs_empty) AS in_empty, \
                v NOT IN (SELECT v FROM rhs_empty) AS not_in_empty \
         FROM lhs ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            // 10 IN (10, NULL) -> true; 10 NOT IN (10, NULL) -> false; 10 IN () -> false; 10 NOT IN () -> true
            vec![s("1"), s("true"), s("false"), s("false"), s("true")],
            // NULL IN (10, NULL) -> NULL; NULL NOT IN (10, NULL) -> NULL; NULL IN () -> false; NULL NOT IN () -> true
            vec![s("2"), None, None, s("false"), s("true")],
        ]
    );
}

#[tokio::test]
async fn select_list_exists_star_multicolumn_compound_and_grouped() {
    let srv = TestServer::start().await;
    exec_ok(
        &srv,
        "CREATE TABLE orders (id INT PRIMARY KEY, dept INT, amt INT) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "CREATE TABLE flags (id INT PRIMARY KEY, dept INT, active BOOLEAN) WITH (engine = 'document_strict')",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO orders (id, dept, amt) VALUES (1, 10, 5), (2, 10, 15), (3, 20, 30)",
    )
    .await;
    exec_ok(
        &srv,
        "INSERT INTO flags (id, dept, active) VALUES (1, 10, true)",
    )
    .await;

    // SELECT * and multi-column EXISTS, plus compound expressions
    let rows = query_cells(
        &srv,
        "SELECT o.id, \
                EXISTS (SELECT * FROM flags f WHERE f.dept = o.dept) AS star_ex, \
                EXISTS (SELECT f.id, f.dept FROM flags f WHERE f.dept = o.dept) AS multi_ex, \
                CASE WHEN EXISTS (SELECT 1 FROM flags f WHERE f.dept = o.dept) THEN 1 ELSE 0 END AS c_ex, \
                NOT (o.dept IN (SELECT f.dept FROM flags f)) AS not_in_expr, \
                EXISTS (SELECT 1 FROM flags f WHERE f.dept = o.dept) OR o.amt > 20 AS or_ex \
         FROM orders o ORDER BY o.id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![s("1"), s("true"), s("true"), s("1"), s("false"), s("true")],
            vec![s("2"), s("true"), s("true"), s("1"), s("false"), s("true")],
            vec![s("3"), s("false"), s("false"), s("0"), s("true"), s("true")],
        ]
    );

    // Grouped query with EXISTS and IN in SELECT list
    let rows = query_cells(
        &srv,
        "SELECT o.dept, \
                SUM(o.amt) AS total_amt, \
                EXISTS (SELECT 1 FROM flags f WHERE f.dept = o.dept) AS flagged, \
                o.dept IN (SELECT f.dept FROM flags f) AS in_flags \
         FROM orders o GROUP BY o.dept ORDER BY o.dept",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![s("10"), s("20"), s("true"), s("true")],
            vec![s("20"), s("30"), s("false"), s("false")],
        ]
    );
}

#[tokio::test]
async fn select_list_exists_unknown_column_raises_42703() {
    let srv = TestServer::start().await;
    exec_ok(
        &srv,
        "CREATE TABLE t588 (id INT PRIMARY KEY) WITH (engine = 'document_strict')",
    )
    .await;

    let err = srv
        .client
        .simple_query("SELECT EXISTS (SELECT no_such_col FROM t588)")
        .await
        .expect_err("unknown column in EXISTS must fail");
    let db_err = err
        .as_db_error()
        .expect("expected postgres DbError for unknown column");
    assert_eq!(db_err.code().code(), "42703");
}
