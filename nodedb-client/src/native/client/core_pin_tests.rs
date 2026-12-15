// SPDX-License-Identifier: Apache-2.0

//! Pinned sessions: transactions, session settings and lost connections.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::Value;
use nodedb_types::error::ErrorDetails;
use nodedb_types::protocol::{
    CAP_MSGPACK, CAP_STREAMING, FRAME_HEADER_LEN, HelloAckFrame, HelloFrame, Limits, NativeRequest,
    NativeResponse, OpCode, RequestFields,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex as TokioMutex;

use super::test_mock::*;
use super::*;
use crate::native::builder::ConnectionBuilder;
use crate::native::token_provider::TokenProvider;

#[tokio::test]
async fn transaction_pins_single_connection_and_unpins_on_commit_and_rollback() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(2)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    assert_eq!(client.pool.idle_len(), 0);
    client.query("SELECT 1").await.expect("q1");
    client.query("SELECT 2").await.expect("q2");
    client.commit().await.expect("commit");
    assert_eq!(client.pool.idle_len(), 1);

    client.begin().await.expect("begin 2");
    assert_eq!(client.pool.idle_len(), 0);
    client.query("SELECT 3").await.expect("q3");
    client.rollback().await.expect("rollback");
    assert_eq!(client.pool.idle_len(), 1);

    let events: Vec<_> = srv
        .events
        .lock()
        .await
        .iter()
        .copied()
        .filter(|(_, op)| *op != OpCode::Ping)
        .collect();
    assert_eq!(events.len(), 7);
    let first_conn = events[0].0;
    assert!(events.iter().all(|(id, _)| *id == first_conn));
    assert_eq!(
        events.iter().map(|(_, op)| *op).collect::<Vec<_>>(),
        vec![
            OpCode::Begin,
            OpCode::Sql,
            OpCode::Sql,
            OpCode::Commit,
            OpCode::Begin,
            OpCode::Sql,
            OpCode::Rollback,
        ]
    );
}

#[tokio::test]
async fn set_parameter_pins_connection_across_show_and_transactions() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(2)
        .build()
        .expect("build");

    // Warm two idle connections in the pool.
    let c1 = client.pool.acquire().await.expect("c1");
    let c2 = client.pool.acquire().await.expect("c2");
    drop((c1, c2));
    assert_eq!(client.pool.idle_len(), 2);

    client.set_parameter("timezone", "UTC").await.expect("set");
    assert_eq!(client.pool.idle_len(), 1);
    assert_eq!(
        client.show_parameter("timezone").await.expect("show"),
        "UTC"
    );

    client.begin().await.expect("begin");
    client.query("SELECT 1").await.expect("sql");
    client.commit().await.expect("commit");
    assert_eq!(
        client
            .show_parameter("timezone")
            .await
            .expect("show after tx"),
        "UTC"
    );
    assert_eq!(client.pool.idle_len(), 1);

    let ops: Vec<_> = srv
        .events
        .lock()
        .await
        .iter()
        .copied()
        .filter(|(_, op)| *op != OpCode::Ping)
        .collect();
    assert_eq!(ops.len(), 6);
    let pinned_id = ops[0].0;
    assert!(ops.iter().all(|(id, _)| *id == pinned_id));
}

#[tokio::test]
async fn commit_and_rollback_server_error_unpins_healthy_connection() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin 1");
    srv.fail_next_commit.store(true, Ordering::SeqCst);
    let err = client.commit().await.expect_err("commit error");
    assert!(matches!(err.details(), ErrorDetails::Storage { .. }));
    assert_eq!(client.pool.idle_len(), 1);
    client.query("SELECT 1").await.expect("post-commit query");

    client.begin().await.expect("begin 2");
    srv.fail_next_rollback.store(true, Ordering::SeqCst);
    let err = client.rollback().await.expect_err("rollback error");
    assert!(matches!(err.details(), ErrorDetails::Storage { .. }));
    assert_eq!(client.pool.idle_len(), 1);
    client.query("SELECT 1").await.expect("post-rollback query");
}

#[tokio::test]
async fn cancelled_pinned_rpc_discards_tainted_conn_and_marks_tx_lost() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    srv.stall_next_sql.store(true, Ordering::SeqCst);
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        client.query("SELECT 1"),
    )
    .await;
    assert!(timed_out.is_err(), "pinned query must time out");

    let lost_q = client
        .query("SELECT 2")
        .await
        .expect_err("lost tx refuses query");
    assert_eq!(lost_q.code(), ErrorCode::SYNC_CONNECTION_FAILED);
    let lost_commit = client.commit().await.expect_err("lost tx fails commit");
    assert_eq!(lost_commit.code(), ErrorCode::SYNC_CONNECTION_FAILED);

    assert_eq!(client.pool.idle_len(), 0);
    let res = client
        .query("SELECT 3")
        .await
        .expect("fresh conn after permit release");
    assert_eq!(res.rows[0][0].as_i64(), Some(1));
    assert_eq!(client.pool.idle_len(), 1);
}

#[tokio::test]
async fn connection_drop_inside_tx_discards_pinned_conn_and_fails_commit() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let client = ConnectionBuilder::new(addr)
        .bearer_token("tok-1")
        .max_connections(1)
        .build()
        .expect("build");

    client.begin().await.expect("begin");
    srv.drop_next_sql.store(true, Ordering::SeqCst);
    let q_err = client
        .query("SELECT 1")
        .await
        .expect_err("tx must not retry silently");
    assert_eq!(q_err.code(), ErrorCode::SYNC_CONNECTION_FAILED);

    let commit_err = client
        .commit()
        .await
        .expect_err("commit after dropped tx fails");
    assert_eq!(commit_err.code(), ErrorCode::SYNC_CONNECTION_FAILED);
    assert_eq!(client.pool.idle_len(), 0);

    client.begin().await.expect("new begin");
    client.query("SELECT 2").await.expect("new sql");
    client.commit().await.expect("new commit");
    assert_eq!(client.pool.idle_len(), 1);
}
