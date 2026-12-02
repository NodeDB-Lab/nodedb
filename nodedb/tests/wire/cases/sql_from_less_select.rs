// SPDX-License-Identifier: BUSL-1.1

//! A SELECT with no FROM clause reads one row of no column, as in
//! PostgreSQL.
//!
//! An aggregate runs over that row: `SELECT count(*)` is 1. WHERE and HAVING
//! keep or drop it, so `SELECT 1 WHERE false` has no row and
//! `SELECT count(*) WHERE false` is 0. A WHERE subquery and a SELECT-list
//! scalar subquery join the row. An aggregate in WHERE or GROUP BY is
//! SQLSTATE `42803`.

use tokio_postgres::types::Type;

use crate::harness::TestServer;

/// Create kv collection `fl_t` with `x` values 3 and 7.
async fn seed(server: &TestServer) {
    server
        .exec("CREATE COLLECTION fl_t (id BIGINT PRIMARY KEY, x BIGINT) WITH (engine = 'kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO fl_t (id, x) VALUES (1, 3), (2, 7)")
        .await
        .unwrap();
}

/// The rows `sql` returns, each as its column texts. NULL reads as "".
async fn rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// `cells` as one expected row.
fn row(cells: &[&str]) -> Vec<Vec<String>> {
    vec![cells.iter().map(|c| (*c).to_string()).collect()]
}

/// The SQLSTATE `sql` fails with.
async fn sqlstate(server: &TestServer, sql: &str) -> String {
    let err = server
        .client
        .simple_query(sql)
        .await
        .expect_err("statement must fail");
    err.as_db_error()
        .map(|db| db.code().code().to_string())
        .unwrap_or_else(|| panic!("{sql}: no SQLSTATE on {err}"))
}

/// The wire type of each column `sql` describes.
async fn column_types(server: &TestServer, sql: &str) -> Vec<Type> {
    let statement = server
        .client
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: prepare: {e}"));
    statement
        .columns()
        .iter()
        .map(|c| c.type_().clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn count_star_counts_the_one_row() {
    let server = TestServer::start().await;

    assert_eq!(rows(&server, "SELECT count(*)").await, row(&["1"]));
    assert_eq!(column_types(&server, "SELECT count(*)").await, [Type::INT8]);
    assert_eq!(rows(&server, "SELECT count(*) + 1 AS n").await, row(&["2"]));
}

/// An alias names the aggregate's column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aliased_aggregate_takes_its_alias() {
    let server = TestServer::start().await;

    let sql = "SELECT count(*) AS n";
    assert_eq!(
        server.query_column_names(sql).await.unwrap(),
        ["n".to_string()]
    );
    assert_eq!(rows(&server, sql).await, row(&["1"]));
}

/// `sum`, `max` and `avg` aggregate their argument over the one row, typed
/// as PostgreSQL types them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregates_read_their_argument_once() {
    let server = TestServer::start().await;

    let sql = "SELECT sum(2) AS s, max(5) AS m, avg(4) AS a";
    let result = rows(&server, sql).await;
    assert_eq!(result.len(), 1, "{sql}: {result:?}");
    assert_eq!(result[0][0], "2", "{sql}");
    assert_eq!(result[0][1], "5", "{sql}");
    let avg: f64 = result[0][2]
        .parse()
        .unwrap_or_else(|e| panic!("{sql}: avg {:?}: {e}", result[0][2]));
    assert_eq!(avg, 4.0, "{sql}");
    assert_eq!(
        column_types(&server, sql).await,
        [Type::INT8, Type::INT4, Type::NUMERIC]
    );
}

/// A plain SELECT list folds at plan time and keeps its PostgreSQL type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plain_select_list_keeps_its_type() {
    let server = TestServer::start().await;

    assert_eq!(rows(&server, "SELECT 1").await, row(&["1"]));
    assert_eq!(column_types(&server, "SELECT 1").await, [Type::INT4]);
}

/// WHERE keeps the one row when it is true, and drops it otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn where_keeps_or_drops_the_one_row() {
    let server = TestServer::start().await;

    assert!(rows(&server, "SELECT 1 WHERE false").await.is_empty());
    assert!(rows(&server, "SELECT 1 WHERE NULL").await.is_empty());
    assert!(rows(&server, "SELECT 1 WHERE 1 = 2").await.is_empty());
    assert_eq!(rows(&server, "SELECT 1 WHERE true").await, row(&["1"]));
    assert_eq!(rows(&server, "SELECT 1 WHERE 1 = 1").await, row(&["1"]));
    assert_eq!(
        column_types(&server, "SELECT 1 WHERE false").await,
        [Type::INT4]
    );
}

/// An aggregate over no row still answers one row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_over_a_dropped_row_is_one_row() {
    let server = TestServer::start().await;

    assert_eq!(
        rows(&server, "SELECT count(*) WHERE false").await,
        row(&["0"])
    );
    assert_eq!(
        rows(&server, "SELECT count(*), max(5) WHERE 1 = 2").await,
        row(&["0", ""])
    );
}

/// HAVING with no GROUP BY makes the one row one group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_keeps_or_drops_the_one_group() {
    let server = TestServer::start().await;

    assert!(rows(&server, "SELECT 1 HAVING false").await.is_empty());
    assert_eq!(rows(&server, "SELECT 1 HAVING true").await, row(&["1"]));
    assert_eq!(
        rows(&server, "SELECT count(*) HAVING count(*) = 1").await,
        row(&["1"])
    );
    assert!(
        rows(&server, "SELECT count(*) HAVING count(*) > 1")
            .await
            .is_empty()
    );
}

/// A GROUP BY over a constant key makes the one row one group. With no row,
/// there is no group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_by_groups_the_one_row() {
    let server = TestServer::start().await;

    assert_eq!(
        rows(&server, "SELECT 1 AS k, count(*) AS n GROUP BY 1").await,
        row(&["1", "1"])
    );
    assert_eq!(
        rows(&server, "SELECT count(*) GROUP BY 1 + 1").await,
        row(&["1"])
    );
    assert!(
        rows(&server, "SELECT count(*) WHERE false GROUP BY 1 + 1")
            .await
            .is_empty()
    );
}

/// An aggregate beside a scalar subquery reads the one row, and the scalar
/// reads its relation once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_beside_a_scalar_subquery() {
    let server = TestServer::start().await;
    seed(&server).await;

    assert_eq!(
        rows(&server, "SELECT count(*), (SELECT max(x) FROM fl_t)").await,
        row(&["1", "7"])
    );
    assert_eq!(
        rows(
            &server,
            "SELECT count(*) AS n, (SELECT max(x) FROM fl_t) AS m WHERE false"
        )
        .await,
        row(&["0", "7"])
    );
}

/// A WHERE subquery joins the one row: EXISTS, NOT EXISTS and a scalar
/// comparison keep or drop it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_where_subquery_keeps_or_drops_the_one_row() {
    let server = TestServer::start().await;
    seed(&server).await;

    assert_eq!(
        rows(&server, "SELECT 1 WHERE EXISTS (SELECT 1 FROM fl_t)").await,
        row(&["1"])
    );
    assert!(
        rows(&server, "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM fl_t)")
            .await
            .is_empty()
    );
    assert!(
        rows(
            &server,
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM fl_t WHERE x > 100)"
        )
        .await
        .is_empty()
    );
    assert_eq!(
        rows(&server, "SELECT 1 WHERE 5 < (SELECT max(x) FROM fl_t)").await,
        row(&["1"])
    );
    assert!(
        rows(&server, "SELECT 1 WHERE 10 < (SELECT max(x) FROM fl_t)")
            .await
            .is_empty()
    );
    assert_eq!(
        rows(
            &server,
            "SELECT count(*) WHERE EXISTS (SELECT 1 FROM fl_t WHERE x > 100)"
        )
        .await,
        row(&["0"])
    );
}

/// A comparison over constants is a boolean in three-valued logic. NULL
/// compared to anything is NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constant_comparisons_are_booleans() {
    let server = TestServer::start().await;

    let sql = "SELECT 1 = 1, 2 > 1, 'a' = 'a', 1 = 2, 'b' < 'a', 1 = NULL";
    assert_eq!(
        rows(&server, sql).await,
        row(&["t", "t", "t", "f", "f", ""])
    );
    assert_eq!(column_types(&server, sql).await, [Type::BOOL; 6]);
}

/// IS NULL, IS NOT NULL, NOT, AND and OR over constants follow
/// three-valued logic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constant_logic_follows_three_valued_logic() {
    let server = TestServer::start().await;

    let sql = "SELECT NULL IS NULL, 1 IS NULL, 1 IS NOT NULL, NOT (1 = 2), NOT (1 = NULL)";
    assert_eq!(rows(&server, sql).await, row(&["t", "f", "t", "t", ""]));
    assert_eq!(column_types(&server, sql).await, [Type::BOOL; 5]);

    let sql = "SELECT true AND NULL, false AND NULL, true OR NULL, false OR NULL";
    assert_eq!(rows(&server, sql).await, row(&["", "f", "t", ""]));
    assert_eq!(column_types(&server, sql).await, [Type::BOOL; 4]);
}

/// A constant WHERE that is no boolean is `42804`, with a FROM clause or
/// without one. An untyped string reads as the boolean it spells.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_boolean_where_is_42804() {
    let server = TestServer::start().await;
    seed(&server).await;

    for sql in [
        "SELECT 1 WHERE 2",
        "SELECT * FROM fl_t WHERE 2",
        "SELECT 1 WHERE 'a' || 'b'",
        "SELECT x FROM fl_t WHERE 1 + 1",
    ] {
        assert_eq!(sqlstate(&server, sql).await, "42804", "{sql}");
    }
    let err = server
        .client
        .simple_query("SELECT 1 WHERE 2")
        .await
        .expect_err("a non-boolean WHERE fails");
    let message = err.as_db_error().map(|db| db.message().to_string());
    assert_eq!(
        message.as_deref(),
        Some("argument of WHERE must be type boolean, not type integer")
    );

    assert_eq!(rows(&server, "SELECT 1 WHERE 't'").await, row(&["1"]));
    assert!(
        rows(&server, "SELECT x FROM fl_t WHERE 'f'")
            .await
            .is_empty()
    );
    assert_eq!(sqlstate(&server, "SELECT 1 WHERE 'maybe'").await, "22P02");
}

/// An aggregate in WHERE or GROUP BY is `42803`, with a FROM clause or
/// without one. `GROUP BY 1` over `count(*)` names that aggregate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aggregate_in_where_or_group_by_is_42803() {
    let server = TestServer::start().await;
    seed(&server).await;

    for sql in [
        "SELECT 1 WHERE count(*) > 0",
        "SELECT id FROM fl_t WHERE count(*) > 0",
        "SELECT count(*) GROUP BY 1",
        "SELECT count(*) FROM fl_t GROUP BY 1",
    ] {
        assert_eq!(sqlstate(&server, sql).await, "42803", "{sql}");
    }
}
