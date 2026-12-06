// SPDX-License-Identifier: BUSL-1.1

//! Regressions for GitHub issues #537 (`UPDATE`/`DELETE` `JOIN` and `USING`)
//! and #538 (`UPDATE`/`DELETE` `WHERE` subqueries and `WITH cte AS (...)` DML)
//! across Document (strict & schemaless), Columnar, Key-Value, and Vector.

use crate::harness::TestServer;
use tokio_postgres::SimpleQueryMessage;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql)
            .await
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}"));
    }
}

async fn affected(srv: &TestServer, sql: &str) -> u64 {
    let msgs = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}"));
    msgs.iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("`{sql}` returned no command tag"))
}

async fn sqlstate(srv: &TestServer, sql: &str) -> String {
    let err = match srv.client.simple_query(sql).await {
        Ok(_) => panic!("`{sql}` succeeded unexpectedly"),
        Err(err) => err,
    };
    err.as_db_error()
        .unwrap_or_else(|| panic!("`{sql}`: expected DB error, got {err:?}"))
        .code()
        .code()
        .to_string()
}

async fn pairs(srv: &TestServer, sql: &str) -> Vec<(String, String)> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .into_iter()
        .map(|row| (row[0].clone(), row[1].clone()))
        .collect()
}

fn kv_pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
    items
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect()
}

async fn assert_dml(
    srv: &TestServer,
    dml_sql: &str,
    expected_count: u64,
    select_sql: &str,
    expected: &[(&str, &str)],
) {
    assert_eq!(
        affected(srv, dml_sql).await,
        expected_count,
        "SQL: {dml_sql}"
    );
    assert_eq!(
        pairs(srv, select_sql).await,
        kv_pairs(expected),
        "after: {dml_sql}"
    );
}

async fn verify_537_rejects_joins_and_using(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION t (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "CREATE COLLECTION p (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            "CREATE COLLECTION e (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            "CREATE COLLECTION t2 (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "INSERT INTO t (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "INSERT INTO p (id) VALUES ('b')",
            "INSERT INTO t2 (id, n) VALUES ('a', 1), ('b', 2)",
            "CREATE COLLECTION ts2",
            "INSERT INTO ts2 (id, n) VALUES ('a', 1), ('b', 2)",
            "CREATE COLLECTION tc (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
            "INSERT INTO tc (id, n) VALUES ('a', 1), ('b', 2)",
            "CREATE COLLECTION tk (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
            "INSERT INTO tk (key, value) VALUES ('a', '1'), ('b', '2')",
        ],
    )
    .await;

    for sql in [
        "UPDATE t JOIN p ON t.id = p.id SET n = 0",
        "DELETE FROM t JOIN p ON t.id = p.id",
        "DELETE t FROM t JOIN p ON t.id = p.id",
        "DELETE FROM t JOIN no_such_collection ON t.id = no_such_collection.id",
        "DELETE FROM t JOIN p ON t.id = p.id WHERE t.n > 2",
        "DELETE FROM t USING p WHERE t.id = p.id",
        "DELETE FROM t USING p",
        "DELETE FROM t2 USING e",
        "UPDATE t JOIN p ON t.id = p.id SET n = 0 WHERE p.id = 'b'",
        "EXPLAIN DELETE FROM t JOIN p ON t.id = p.id",
        "UPDATE ts2 JOIN p ON ts2.id = p.id SET n = 0",
        "DELETE ts2 FROM ts2 JOIN p ON ts2.id = p.id",
        "DELETE FROM ts2 JOIN p ON ts2.id = p.id",
        "UPDATE tc JOIN p ON tc.id = p.id SET n = 0",
        "DELETE tc FROM tc JOIN p ON tc.id = p.id",
        "DELETE FROM tc JOIN p ON tc.id = p.id",
        "UPDATE tk JOIN p ON tk.key = p.id SET value = 'z'",
        "DELETE tk FROM tk JOIN p ON tk.key = p.id",
        "DELETE FROM tk JOIN p ON tk.key = p.id",
    ] {
        assert_eq!(sqlstate(srv, sql).await, "0A000", "SQL: {sql}");
    }

    assert_eq!(
        pairs(srv, "SELECT id, n FROM t ORDER BY id").await,
        kv_pairs(&[("a", "1"), ("b", "2"), ("c", "3")])
    );
    assert_eq!(
        pairs(srv, "SELECT id, n FROM t2 ORDER BY id").await,
        kv_pairs(&[("a", "1"), ("b", "2")])
    );
    assert_eq!(
        pairs(srv, "SELECT id, n FROM ts2 ORDER BY id").await,
        kv_pairs(&[("a", "1"), ("b", "2")])
    );
    assert_eq!(
        pairs(srv, "SELECT id, n FROM tc ORDER BY id").await,
        kv_pairs(&[("a", "1"), ("b", "2")])
    );
    assert_eq!(
        pairs(srv, "SELECT key, value FROM tk ORDER BY key").await,
        kv_pairs(&[("a", "1"), ("b", "2")])
    );

    exec_all(srv, &["BEGIN"]).await;
    assert_eq!(
        sqlstate(srv, "UPDATE t JOIN p ON t.id = p.id SET n = 0").await,
        "0A000"
    );
    exec_all(srv, &["ROLLBACK"]).await;

    assert_dml(
        srv,
        "UPDATE t SET n = 5 FROM p WHERE t.id = p.id",
        1,
        "SELECT id, n FROM t ORDER BY id",
        &[("a", "1"), ("b", "5"), ("c", "3")],
    )
    .await;
    assert_dml(
        srv,
        "MERGE INTO t USING p ON t.id = p.id WHEN MATCHED THEN DELETE",
        1,
        "SELECT id, n FROM t ORDER BY id",
        &[("a", "1"), ("c", "3")],
    )
    .await;
}

async fn verify_538_repros_and_engines(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION u (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "CREATE COLLECTION pick (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            "INSERT INTO u (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "INSERT INTO pick (id) VALUES ('b')",
            "CREATE COLLECTION us",
            "INSERT INTO us (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "CREATE COLLECTION uc (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
            "INSERT INTO uc (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)",
            "CREATE COLLECTION uk (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
            "INSERT INTO uk (key, value) VALUES ('a', '1'), ('b', '2'), ('c', '3')",
        ],
    )
    .await;

    let check_u = "SELECT id, n FROM u ORDER BY id";
    assert_dml(
        srv,
        "UPDATE u SET n = 9 WHERE id IN (SELECT id FROM u ORDER BY id LIMIT 1)",
        1,
        check_u,
        &[("a", "9"), ("b", "2"), ("c", "3")],
    )
    .await;
    assert_dml(
        srv,
        "UPDATE u SET n = 8 WHERE id IN (SELECT id FROM pick)",
        1,
        check_u,
        &[("a", "9"), ("b", "8"), ("c", "3")],
    )
    .await;
    assert_dml(
        srv,
        "WITH s AS (SELECT id FROM u ORDER BY id LIMIT 1) UPDATE u SET n = 6 FROM s WHERE u.id = s.id",
        1,
        check_u,
        &[("a", "6"), ("b", "8"), ("c", "3")],
    )
    .await;
    assert_dml(
        srv,
        "WITH s AS (SELECT id, n * 10 AS scaled FROM u ORDER BY id DESC LIMIT 1) \
         UPDATE u SET n = s.scaled FROM s WHERE u.id = s.id",
        1,
        check_u,
        &[("a", "6"), ("b", "8"), ("c", "30")],
    )
    .await;
    assert_dml(
        srv,
        "WITH s AS (SELECT id FROM pick) DELETE FROM u WHERE id IN (SELECT id FROM s)",
        1,
        check_u,
        &[("a", "6"), ("c", "30")],
    )
    .await;
    assert_dml(
        srv,
        "DELETE FROM u WHERE id IN (SELECT id FROM u ORDER BY id LIMIT 1)",
        1,
        check_u,
        &[("c", "30")],
    )
    .await;

    exec_all(srv, &["INSERT INTO u (id, n) VALUES ('a', 1), ('b', 2)"]).await;
    assert_dml(
        srv,
        "DELETE FROM u WHERE EXISTS (SELECT 1 FROM pick WHERE pick.id = u.id)",
        1,
        check_u,
        &[("a", "1"), ("c", "30")],
    )
    .await;

    exec_all(srv, &["INSERT INTO u (id, n) VALUES ('b', 2)"]).await;
    assert_dml(
        srv,
        "DELETE FROM u WHERE id NOT IN (SELECT id FROM pick)",
        2,
        check_u,
        &[("b", "2")],
    )
    .await;
    assert_eq!(
        affected(
            srv,
            "DELETE FROM u WHERE NOT EXISTS (SELECT 1 FROM pick WHERE pick.id = u.id)"
        )
        .await,
        0
    );

    for (tbl, key_col, val_col, v1, v9) in [
        ("us", "id", "n", "1", "9"),
        ("uc", "id", "n", "1", "9"),
        ("uk", "key", "value", "'1'", "'9'"),
    ] {
        let sel = format!("SELECT {key_col}, {val_col} FROM {tbl} ORDER BY {key_col}");
        let up_self = format!(
            "UPDATE {tbl} SET {val_col} = {v9} WHERE {key_col} IN \
             (SELECT {key_col} FROM {tbl} ORDER BY {key_col} LIMIT 1)"
        );
        assert_eq!(affected(srv, &up_self).await, 1, "{up_self}");
        let up_pick =
            format!("UPDATE {tbl} SET {val_col} = {v1} WHERE {key_col} IN (SELECT id FROM pick)");
        assert_eq!(affected(srv, &up_pick).await, 1, "{up_pick}");
        let del_ex = format!(
            "DELETE FROM {tbl} tgt WHERE EXISTS (SELECT 1 FROM pick WHERE pick.id = tgt.{key_col})"
        );
        assert_dml(srv, &del_ex, 1, &sel, &[("a", "9"), ("c", "3")]).await;
        let del_not_in = format!("DELETE FROM {tbl} WHERE {key_col} NOT IN (SELECT id FROM pick)");
        assert_dml(srv, &del_not_in, 2, &sel, &[]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_537_joins_and_using_refused_preserving_rows() {
    let srv = TestServer::start().await;
    verify_537_rejects_joins_and_using(&srv).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_538_where_subqueries_and_with_cte_single_core() {
    let srv = TestServer::start().await;
    verify_538_repros_and_engines(&srv).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_537_538_multicore() {
    let srv = TestServer::start_multicores(4).await;
    verify_537_rejects_joins_and_using(&srv).await;
    verify_538_repros_and_engines(&srv).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_538_edge_cases_3vl_txns_params_rowid_composite_and_vector() {
    let server = TestServer::start().await;
    let srv = &server;
    exec_all(
        srv,
        &[
            "CREATE COLLECTION items (id TEXT PRIMARY KEY, tag TEXT) WITH (engine='document_strict')",
            "INSERT INTO items (id, tag) VALUES ('i1', 'x'), ('i2', 'y'), ('i3', NULL)",
            "CREATE COLLECTION refs (id TEXT PRIMARY KEY, ord INT, tag TEXT) WITH (engine='document_strict')",
            "INSERT INTO refs (id, ord, tag) VALUES ('r1', 1, 'x'), ('r2', 2, NULL)",
            "CREATE COLLECTION pick (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            "INSERT INTO pick (id) VALUES ('p1')",
            "CREATE COLLECTION u (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "INSERT INTO u (id, n) VALUES ('a', 1), ('b', 2)",
            "CREATE COLLECTION rowid_t (v INT) WITH (engine='document_strict')",
            "INSERT INTO rowid_t (v) VALUES (10), (20)",
            "CREATE COLLECTION comp_c (a INT PRIMARY KEY, b TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
            "INSERT INTO comp_c (a, b, v) VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30)",
            "CREATE COLLECTION vp (id TEXT PRIMARY KEY, vec VECTOR(3), n INT) \
             WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
            "INSERT INTO vp (id, vec, n) VALUES ('v1', ARRAY[1.0, 0.0, 0.0], 1), ('v2', ARRAY[0.0, 1.0, 0.0], 2)",
        ],
    )
    .await;

    // 3VL NULL semantics in NOT IN, plus LIMIT 0 / OFFSET past end -> 0 rows.
    assert_eq!(
        affected(
            srv,
            "DELETE FROM items WHERE tag NOT IN (SELECT tag FROM refs)"
        )
        .await,
        0
    );
    assert_dml(
        srv,
        "DELETE FROM items WHERE tag NOT IN (SELECT tag FROM refs ORDER BY ord LIMIT 1)",
        1,
        "SELECT id, tag FROM items ORDER BY id",
        &[("i1", "x"), ("i3", "")],
    )
    .await;
    assert_eq!(
        affected(
            srv,
            "UPDATE u SET n = 99 WHERE id IN (SELECT id FROM u LIMIT 0)"
        )
        .await,
        0
    );
    assert_eq!(
        affected(
            srv,
            "DELETE FROM u WHERE id IN (SELECT id FROM u OFFSET 100)"
        )
        .await,
        0
    );

    // EXPLAIN and RETURNING on WHERE subquery DML.
    srv.query_rows("EXPLAIN UPDATE u SET n = 5 WHERE id IN (SELECT id FROM pick)")
        .await
        .expect("EXPLAIN succeeds");
    assert_eq!(
        pairs(
            srv,
            "UPDATE u SET n = 55 WHERE id IN (SELECT id FROM u ORDER BY id LIMIT 1) RETURNING id, n"
        )
        .await,
        kv_pairs(&[("a", "55")])
    );

    // Explicit transaction: uncommitted staged rows visible; ROLLBACK reverts.
    exec_all(
        srv,
        &[
            "BEGIN",
            "INSERT INTO pick (id) VALUES ('b')",
            "DELETE FROM u WHERE id IN (SELECT id FROM pick)",
            "ROLLBACK",
        ],
    )
    .await;
    assert_eq!(
        pairs(srv, "SELECT id, n FROM u ORDER BY id").await,
        kv_pairs(&[("a", "55"), ("b", "2")])
    );
    exec_all(
        srv,
        &[
            "BEGIN",
            "INSERT INTO pick (id) VALUES ('b')",
            "DELETE FROM u WHERE id IN (SELECT id FROM pick)",
            "COMMIT",
        ],
    )
    .await;
    assert_eq!(
        pairs(srv, "SELECT id, n FROM u ORDER BY id").await,
        kv_pairs(&[("a", "55")])
    );

    // Prepared $1/$2 placeholder binding in UPDATE WHERE subquery.
    let stmt = srv
        .client
        .prepare(
            "UPDATE u SET n = $1 WHERE id IN (SELECT id FROM u WHERE n >= $2 ORDER BY id LIMIT 1)",
        )
        .await
        .expect("prepare");
    assert_eq!(
        srv.client
            .execute(&stmt, &[&77i32, &50i32])
            .await
            .expect("execute"),
        1
    );
    assert_eq!(
        pairs(srv, "SELECT id, n FROM u ORDER BY id").await,
        kv_pairs(&[("a", "77")])
    );

    // Auto-_rowid strict collection, composite-PK columnar, and vector-primary.
    assert_eq!(
        affected(srv, "UPDATE rowid_t SET v = 99 WHERE _rowid IN (SELECT _rowid FROM rowid_t ORDER BY v LIMIT 1)").await,
        1
    );
    let rowid_vals: Vec<String> = srv
        .query_rows("SELECT v FROM rowid_t ORDER BY v")
        .await
        .expect("rowid_t")
        .into_iter()
        .map(|r| r[0].clone())
        .collect();
    assert_eq!(rowid_vals, vec!["20", "99"]);
    assert_dml(
        srv,
        "UPDATE comp_c SET v = 99 WHERE b IN (SELECT DISTINCT b FROM comp_c WHERE v = 20)",
        1,
        "SELECT a, v FROM comp_c WHERE b = 'y' ORDER BY a",
        &[("1", "99")],
    )
    .await;
    assert_dml(
        srv,
        "DELETE FROM vp WHERE id IN (SELECT id FROM vp ORDER BY id LIMIT 1)",
        1,
        "SELECT id, n FROM vp ORDER BY id",
        &[("v2", "2")],
    )
    .await;
}
