// SPDX-License-Identifier: BUSL-1.1

//! Transactional DDL rollback safety and fail-closed guards.
//!
//! Bufferable catalog DDL (`DROP COLLECTION` soft-drop, retention policies,
//! spatial/sparse index registry and ownership rows) buffers inside `BEGIN` and
//! rolls back cleanly without leaking catalog or Data Plane state. Irreversible
//! Data Plane or storage-mutating DDL (`DROP COLLECTION ... PURGE`,
//! `REFRESH MATERIALIZED VIEW`, `ALTER COLLECTION ... ADD MATERIALIZED_SUM`)
//! fails closed inside an active transaction with SQLSTATE `25001`
//! (`active_sql_transaction`).

use crate::harness::TestServer;

async fn assert_fails_25001(server: &TestServer, sql: &str) {
    let err = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("expected SQLSTATE 25001 for `{sql}`"));
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DbError for `{sql}`, got {err:?}"));
    assert_eq!(
        db.code().code(),
        "25001",
        "unexpected SQLSTATE for `{sql}`: {} ({})",
        db.code().code(),
        db.message()
    );
    assert!(
        db.message()
            .to_lowercase()
            .contains("cannot run inside a transaction block"),
        "expected 'cannot run inside a transaction block' for `{sql}`, got: {}",
        db.message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rollback_restores_dropped_collection_rows_indexes_and_serial_sequence() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION t_drop_rb FIELDS (id SERIAL, code TEXT, amount INT)")
        .await
        .unwrap();
    server
        .exec("CREATE INDEX idx_t_drop_rb_code ON t_drop_rb(code)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO t_drop_rb (code, amount) VALUES ('a', 10), ('b', 20)")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server.exec("DROP COLLECTION t_drop_rb").await.unwrap();
    assert!(
        server.exec("SELECT id FROM t_drop_rb").await.is_err(),
        "dropped collection must look absent to its own transaction before ROLLBACK"
    );
    server.exec("ROLLBACK").await.unwrap();

    let collections = server.query_text("SHOW COLLECTIONS").await.unwrap();
    assert!(
        collections.iter().any(|c| c == "t_drop_rb"),
        "ROLLBACK must restore dropped collection, saw {collections:?}"
    );

    let indexes = server.query_text("SHOW INDEXES").await.unwrap();
    assert!(
        indexes.iter().any(|i| i == "idx_t_drop_rb_code"),
        "ROLLBACK must preserve collection indexes, saw {indexes:?}"
    );

    let sequences = server.query_text("SHOW SEQUENCES").await.unwrap();
    assert!(
        sequences.iter().any(|s| s == "t_drop_rb_id_seq"),
        "ROLLBACK must restore implicit SERIAL sequence, saw {sequences:?}"
    );

    let rows = server
        .query_text("SELECT code FROM t_drop_rb ORDER BY code")
        .await
        .unwrap();
    assert_eq!(rows, vec!["a".to_string(), "b".to_string()]);

    let indexed = server
        .query_text("SELECT code FROM t_drop_rb WHERE code = 'a'")
        .await
        .unwrap();
    assert_eq!(indexed, vec!["a".to_string()]);

    server
        .exec("INSERT INTO t_drop_rb (code, amount) VALUES ('c', 30)")
        .await
        .unwrap();
    let next_id = server
        .query_text("SELECT id FROM t_drop_rb WHERE code = 'c'")
        .await
        .unwrap();
    assert_eq!(next_id, vec!["3".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn error_then_rollback_after_drop_collection_restores_collection() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION t_drop_err (id TEXT PRIMARY KEY, val INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO t_drop_err (id, val) VALUES ('k1', 42)")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server.exec("DROP COLLECTION t_drop_err").await.unwrap();
    assert!(
        server
            .exec("SELECT * FROM nonexistent_table_rollback_err")
            .await
            .is_err()
    );
    server.exec("ROLLBACK").await.unwrap();

    let collections = server.query_text("SHOW COLLECTIONS").await.unwrap();
    assert!(collections.iter().any(|c| c == "t_drop_err"));
    let rows = server
        .query_text("SELECT val FROM t_drop_err WHERE id = 'k1'")
        .await
        .unwrap();
    assert_eq!(rows, vec!["42".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_collection_purge_fails_closed_in_transaction_with_25001() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION t_purge_guard (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO t_purge_guard (id, v) VALUES ('k1', 7)")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    assert_fails_25001(&server, "DROP COLLECTION t_purge_guard PURGE").await;
    server.exec("ROLLBACK").await.unwrap();

    let collections = server.query_text("SHOW COLLECTIONS").await.unwrap();
    assert!(
        collections.iter().any(|c| c == "t_purge_guard"),
        "failed DROP PURGE must leave collection intact"
    );
    let rows = server
        .query_text("SELECT v FROM t_purge_guard WHERE id = 'k1'")
        .await
        .unwrap();
    assert_eq!(rows, vec!["7".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_materialized_view_fails_closed_in_transaction_with_25001() {
    let server = TestServer::start().await;

    server.exec("CREATE COLLECTION mv_guard_src").await.unwrap();
    server
        .exec("INSERT INTO mv_guard_src { id: 'r1', v: 1 }")
        .await
        .unwrap();
    server
        .exec("CREATE MATERIALIZED VIEW mv_guard ON mv_guard_src AS SELECT id, v FROM mv_guard_src")
        .await
        .unwrap();
    server
        .exec("REFRESH MATERIALIZED VIEW mv_guard")
        .await
        .unwrap();

    server
        .exec("INSERT INTO mv_guard_src { id: 'r2', v: 2 }")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    assert_fails_25001(&server, "REFRESH MATERIALIZED VIEW mv_guard").await;
    server.exec("ROLLBACK").await.unwrap();

    let rows = server
        .query_text("SELECT id FROM mv_guard ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec!["r1".to_string()],
        "failed REFRESH in transaction must leave MV rows intact"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_materialized_sum_fails_closed_in_transaction_with_25001() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION ms_guard_acct (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION ms_guard_post (id TEXT PRIMARY KEY, acct_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO ms_guard_acct (id) VALUES ('acc')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ms_guard_post (id, acct_id, amount) VALUES ('p1', 'acc', '10')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    assert_fails_25001(
        &server,
        "ALTER COLLECTION ms_guard_acct ADD COLUMN balance DECIMAL \
         MATERIALIZED_SUM SOURCE ms_guard_post \
         ON ms_guard_post.acct_id = ms_guard_acct.id VALUE ms_guard_post.amount",
    )
    .await;
    server.exec("ROLLBACK").await.unwrap();

    assert!(
        server
            .exec("SELECT balance FROM ms_guard_acct")
            .await
            .is_err(),
        "failed ADD MATERIALIZED_SUM must leave target schema untouched"
    );
    let rows = server
        .query_text("SELECT id FROM ms_guard_acct")
        .await
        .unwrap();
    assert_eq!(rows, vec!["acc".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_policy_and_spatial_sparse_indexes_roll_back_cleanly() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION ts_rp_rb \
             COLUMNS (id TEXT, ts BIGINT TIME_KEY, val FLOAT) WITH (engine='timeseries')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION geo_rb (id TEXT PRIMARY KEY, loc TEXT, terms TEXT) \
             WITH (engine='document_schemaless')",
        )
        .await
        .unwrap();

    // Uncommitted retention policy creation is visible within its txn and vanishes on ROLLBACK.
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE RETENTION POLICY rp_rb ON ts_rp_rb (RAW RETAIN '7d')")
        .await
        .unwrap();
    let in_txn = server.query_text("SHOW RETENTION POLICIES").await.unwrap();
    assert!(in_txn.iter().any(|p| p == "rp_rb"));
    assert!(
        server
            .exec("CREATE RETENTION POLICY rp_other ON ts_rp_rb (RAW RETAIN '7d')")
            .await
            .is_err(),
        "second policy on same collection must still be blocked by uncommitted overlay"
    );
    server.exec("ROLLBACK").await.unwrap();

    let after_rb = server.query_text("SHOW RETENTION POLICIES").await.unwrap();
    assert!(
        !after_rb.iter().any(|p| p == "rp_rb"),
        "ROLLBACK must leave no retention policy registered, saw {after_rb:?}"
    );

    // Committed retention policy survives a rolled-back DROP RETENTION POLICY.
    server
        .exec("CREATE RETENTION POLICY rp_keep ON ts_rp_rb (RAW RETAIN '7d')")
        .await
        .unwrap();
    server.exec("BEGIN").await.unwrap();
    server.exec("DROP RETENTION POLICY rp_keep").await.unwrap();
    assert!(
        !server
            .query_text("SHOW RETENTION POLICIES")
            .await
            .unwrap()
            .iter()
            .any(|p| p == "rp_keep"),
        "dropped policy must appear absent inside its own txn"
    );
    server.exec("ROLLBACK").await.unwrap();
    assert!(
        server
            .query_text("SHOW RETENTION POLICIES")
            .await
            .unwrap()
            .iter()
            .any(|p| p == "rp_keep"),
        "ROLLBACK must restore dropped retention policy"
    );

    // Spatial and sparse indexes + owner overlay roll back cleanly.
    server.exec("BEGIN").await.unwrap();
    server
        .exec("CREATE SPATIAL INDEX sp_rb ON geo_rb(loc)")
        .await
        .unwrap();
    server
        .exec("CREATE SPARSE INDEX sr_rb ON geo_rb(terms)")
        .await
        .unwrap();
    let idx_in_txn = server.query_text("SHOW INDEXES").await.unwrap();
    assert!(idx_in_txn.iter().any(|i| i == "sp_rb"));
    assert!(idx_in_txn.iter().any(|i| i == "sr_rb"));
    server.exec("DROP INDEX sp_rb").await.unwrap();
    server.exec("ROLLBACK").await.unwrap();

    let idx_after_rb = server.query_text("SHOW INDEXES").await.unwrap();
    assert!(!idx_after_rb.iter().any(|i| i == "sp_rb"));
    assert!(!idx_after_rb.iter().any(|i| i == "sr_rb"));

    server
        .exec("CREATE SPATIAL INDEX sp_keep ON geo_rb(loc)")
        .await
        .unwrap();
    server.exec("BEGIN").await.unwrap();
    server.exec("DROP INDEX sp_keep").await.unwrap();
    server.exec("ROLLBACK").await.unwrap();
    assert!(
        server
            .query_text("SHOW INDEXES")
            .await
            .unwrap()
            .iter()
            .any(|i| i == "sp_keep"),
        "ROLLBACK must preserve dropped spatial index"
    );
    server.exec("DROP INDEX sp_keep").await.unwrap();
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dispatch_failure_after_drop_collection_compensates_cleanly() {
    let server = TestServer::start_with_failpoints(
        "commit::single_shard_redo_commit=fail(injected dispatch failure)",
    )
    .await;

    server
        .exec("CREATE COLLECTION t_drop_comp (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO t_drop_comp (id, v) VALUES ('keep', 99)")
        .await
        .unwrap();
    server
        .exec("CREATE COLLECTION t_side_dml (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .unwrap();

    server.exec("BEGIN").await.unwrap();
    server.exec("DROP COLLECTION t_drop_comp").await.unwrap();
    server
        .exec("INSERT INTO t_side_dml (id, v) VALUES ('x', 1)")
        .await
        .unwrap();

    let commit_result = server.exec("COMMIT").await;
    assert!(
        commit_result.is_err(),
        "COMMIT must abort when the buffered DML dispatch fails, got: {commit_result:?}"
    );

    let collections = server.query_text("SHOW COLLECTIONS").await.unwrap();
    assert!(
        collections.iter().any(|c| c == "t_drop_comp"),
        "compensated COMMIT abort must restore the dropped collection, saw {collections:?}"
    );
    let rows = server
        .query_text("SELECT v FROM t_drop_comp WHERE id = 'keep'")
        .await
        .unwrap();
    assert_eq!(rows, vec!["99".to_string()]);
    assert!(
        server
            .query_text("SELECT id FROM t_side_dml")
            .await
            .unwrap()
            .is_empty()
    );
}
