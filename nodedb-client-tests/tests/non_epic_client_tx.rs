// SPDX-License-Identifier: BUSL-1.1

//! Integration tests for `#757`: shared `NodeDbTransaction`, `NodeDb::begin`,
//! and `retry_tx` across both `NativeClient` and `NodeDbRemote` through
//! `Arc<dyn NodeDb>`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nodedb_client::native::pool::PoolConfig;
use nodedb_client::{NativeClient, NodeDb, NodeDbRemote, RetryConfig, Value, retry_tx};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::protocol::AuthMethod;

fn native_client(server: &TestServer) -> Arc<dyn NodeDb> {
    let cfg = PoolConfig::new(
        format!("127.0.0.1:{}", server.native_port),
        AuthMethod::Trust {
            username: "nodedb".into(),
        },
    );
    Arc::new(NativeClient::new(cfg))
}

async fn remote_client(server: &TestServer) -> Arc<dyn NodeDb> {
    let conn_str = format!(
        "host=127.0.0.1 port={} user=nodedb dbname=default",
        server.pg_port
    );
    Arc::new(
        NodeDbRemote::connect(&conn_str)
            .await
            .expect("pgwire connect"),
    )
}

async fn row_count(db: &Arc<dyn NodeDb>, table: &str, id: &str) -> usize {
    let sql = format!("SELECT id FROM {table} WHERE id = '{id}'");
    db.execute_sql(&sql, &[])
        .await
        .expect("select count")
        .rows
        .len()
}

async fn run_lifecycle_checks(db: &Arc<dyn NodeDb>, table: &str) {
    db.execute_sql(
        &format!(
            "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, val BIGINT) \
             WITH (engine='document_strict')"
        ),
        &[],
    )
    .await
    .expect("create collection");

    // 1. commit persists
    let mut tx = db.begin().await.expect("begin commit");
    tx.execute_sql(
        &format!("INSERT INTO {table} (id, val) VALUES ($1, $2)"),
        &[Value::String("committed".into()), Value::Integer(1)],
    )
    .await
    .expect("insert committed");
    tx.commit().await.expect("commit");
    assert_eq!(row_count(db, table, "committed").await, 1);

    // 2. rollback discards
    let mut tx = db.begin().await.expect("begin rollback");
    tx.execute_sql(
        &format!("INSERT INTO {table} (id, val) VALUES ($1, $2)"),
        &[Value::String("rolled_back".into()), Value::Integer(2)],
    )
    .await
    .expect("insert rolled_back");
    tx.rollback().await.expect("rollback");
    assert_eq!(row_count(db, table, "rolled_back").await, 0);

    // 3. drop without commit/rollback rolls back cleanly and frees the handle
    {
        let mut tx = db.begin().await.expect("begin drop");
        tx.execute_sql(
            &format!("INSERT INTO {table} (id, val) VALUES ($1, $2)"),
            &[Value::String("dropped".into()), Value::Integer(3)],
        )
        .await
        .expect("insert dropped");
    }
    // Give RemoteTx's spawned ROLLBACK task a moment to complete and release the mutex.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(row_count(db, table, "dropped").await, 0);
}

async fn run_retry_conflict_check(db: &Arc<dyn NodeDb>, other: &Arc<dyn NodeDb>, table: &str) {
    db.execute_sql(
        &format!(
            "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, val BIGINT) \
             WITH (engine='document_strict')"
        ),
        &[],
    )
    .await
    .expect("create retry table");
    db.execute_sql(
        &format!("INSERT INTO {table} (id, val) VALUES ('k1', 10)"),
        &[],
    )
    .await
    .expect("seed k1");

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_op = Arc::clone(&attempts);
    let other_for_op = Arc::clone(other);
    let table_owned = table.to_owned();

    let final_val = retry_tx(db.as_ref(), &RetryConfig { max_attempts: 4 }, move |tx| {
        let attempts = Arc::clone(&attempts_for_op);
        let other = Arc::clone(&other_for_op);
        let table = table_owned.clone();
        Box::pin(async move {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            let res = tx
                .execute_sql(&format!("SELECT val FROM {table} WHERE id = 'k1'"), &[])
                .await?;
            assert_eq!(res.rows.len(), 1);
            if attempt == 0 {
                // Concurrent write on a separate session invalidates attempt 0's read set.
                other
                    .execute_sql(&format!("UPDATE {table} SET val = 99 WHERE id = 'k1'"), &[])
                    .await?;
            }
            let next_val = if attempt == 0 { 20 } else { 100 };
            tx.execute_sql(
                &format!("UPDATE {table} SET val = $1 WHERE id = 'k1'"),
                &[Value::Integer(next_val)],
            )
            .await?;
            Ok(next_val)
        })
    })
    .await
    .expect("retry_tx must recover from 40001 conflict");

    assert_eq!(final_val, 100);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn native_client_begin_lifecycle_and_retry_tx() {
    let server = TestServer::start().await;
    let db = native_client(&server);
    let other = native_client(&server);

    run_lifecycle_checks(&db, "ne_tx_native").await;
    run_retry_conflict_check(&db, &other, "ne_retry_native").await;

    server.graceful_shutdown().await;
}

#[tokio::test]
async fn remote_client_begin_lifecycle_and_retry_tx() {
    let server = TestServer::start().await;
    let db = remote_client(&server).await;
    let other = remote_client(&server).await;

    run_lifecycle_checks(&db, "ne_tx_remote").await;
    run_retry_conflict_check(&db, &other, "ne_retry_remote").await;

    server.graceful_shutdown().await;
}
