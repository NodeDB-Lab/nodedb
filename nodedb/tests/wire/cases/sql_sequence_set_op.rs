// SPDX-License-Identifier: BUSL-1.1

//! Sequence accessors in the branches of a statement's own set operation.
//!
//! PostgreSQL evaluates `nextval` and `currval` in any branch of `UNION`,
//! `INTERSECT` or `EXCEPT`, against the session's sequence state. Branches
//! run in order, so a `currval` in a later branch reads an earlier branch's
//! `nextval`. A `nextval` in a branch is the session's `currval` for the
//! statements after it. A `currval` before any `nextval` in the session is
//! SQLSTATE `55000`.

use crate::harness::TestServer;

/// Create sequence `s` and a kv collection `t` with rows `1`, `2`, `3`.
async fn seed(server: &TestServer) {
    server.exec("CREATE SEQUENCE s").await.unwrap();
    server
        .exec("CREATE COLLECTION t (id BIGINT PRIMARY KEY, v TEXT) WITH (engine = 'kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO t (id, v) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await
        .unwrap();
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
        .unwrap_or_else(|| panic!("no SQLSTATE on {err}"))
}

/// A `currval` branch after a `nextval` branch reads that branch's value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn currval_in_a_later_union_all_branch_reads_the_earlier_nextval() {
    let server = TestServer::start().await;
    seed(&server).await;

    let rows = server
        .query_text(
            "SELECT nextval('s') AS v FROM t WHERE id = 1 \
             UNION ALL SELECT currval('s') FROM t WHERE id = 1",
        )
        .await
        .unwrap();
    assert_eq!(rows, vec!["1".to_string(), "1".to_string()]);
}

/// The same holds for FROM-less branches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn currval_in_a_from_less_union_all_branch_reads_the_earlier_nextval() {
    let server = TestServer::start().await;
    seed(&server).await;

    let rows = server
        .query_text("SELECT nextval('s') UNION ALL SELECT currval('s')")
        .await
        .unwrap();
    assert_eq!(rows, vec!["1".to_string(), "1".to_string()]);
}

/// `currval` in a branch before any `nextval` in the session is `55000`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn currval_in_a_branch_before_any_nextval_is_55000() {
    let server = TestServer::start().await;
    seed(&server).await;

    assert_eq!(
        sqlstate(
            &server,
            "SELECT currval('s') AS v FROM t WHERE id = 1 \
             UNION ALL SELECT nextval('s') FROM t WHERE id = 1",
        )
        .await,
        "55000"
    );
}

/// A `nextval` in a set-operation branch is the session's `currval` for the
/// next statement, on the constant path and on the row path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nextval_in_a_branch_is_currval_in_the_next_statement() {
    let server = TestServer::start().await;
    seed(&server).await;

    let mut drawn = server
        .query_text(
            "SELECT nextval('s') AS v FROM t \
             UNION ALL SELECT nextval('s') FROM t WHERE id = 1",
        )
        .await
        .unwrap();
    drawn.sort_by_key(|value| value.parse::<i64>().unwrap());
    assert_eq!(drawn, vec!["1", "2", "3", "4"]);

    let constant = server.query_text("SELECT currval('s')").await.unwrap();
    assert_eq!(constant, vec!["4".to_string()]);
    let per_row = server
        .query_text("SELECT currval('s') AS c FROM t WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(per_row, vec!["4".to_string()]);
}

/// `UNION`, `INTERSECT` and `EXCEPT` compare the values each branch drew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_set_operations_compare_the_drawn_values() {
    let server = TestServer::start().await;
    seed(&server).await;
    server.exec("CREATE SEQUENCE u").await.unwrap();
    server.exec("CREATE SEQUENCE i").await.unwrap();
    server.exec("CREATE SEQUENCE e").await.unwrap();

    let union = server
        .query_text(
            "SELECT nextval('u') AS v FROM t WHERE id = 1 \
             UNION SELECT currval('u') FROM t WHERE id = 1",
        )
        .await
        .unwrap();
    assert_eq!(union, vec!["1".to_string()]);

    let intersect = server
        .query_text(
            "SELECT nextval('i') AS v FROM t WHERE id = 1 \
             INTERSECT SELECT currval('i') FROM t WHERE id = 1",
        )
        .await
        .unwrap();
    assert_eq!(intersect, vec!["1".to_string()]);

    let except = server
        .query_text(
            "SELECT nextval('e') AS v FROM t WHERE id = 1 \
             EXCEPT SELECT currval('e') FROM t WHERE id = 1",
        )
        .await
        .unwrap();
    assert!(except.is_empty(), "EXCEPT of equal values: {except:?}");
}

/// One session's `nextval` in a branch is not another session's `currval`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_nextval_stays_in_its_own_session() {
    let server = TestServer::start().await;
    seed(&server).await;
    server
        .exec("CREATE USER seq_other PASSWORD 'seq-other-secret-1'")
        .await
        .unwrap();
    server
        .exec("GRANT ROLE readwrite TO seq_other")
        .await
        .unwrap();

    server
        .query_text(
            "SELECT nextval('s') AS v FROM t WHERE id = 1 \
             UNION ALL SELECT nextval('s') FROM t WHERE id = 2",
        )
        .await
        .unwrap();

    let (other, handle) = server
        .connect_as("seq_other", "seq-other-secret-1")
        .await
        .unwrap();
    let err = other
        .simple_query("SELECT currval('s') AS c FROM t WHERE id = 1")
        .await
        .expect_err("another session holds no currval");
    assert_eq!(
        err.as_db_error().map(|db| db.code().code().to_string()),
        Some("55000".to_string())
    );
    drop(other);
    handle.abort();
}
