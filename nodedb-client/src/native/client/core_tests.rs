use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nodedb_types::error::ErrorDetails;
use tokio::sync::Mutex as TokioMutex;

use super::test_mock::*;
use super::*;
use crate::native::builder::ConnectionBuilder;
use crate::native::token_provider::TokenProvider;

#[tokio::test]
async fn auth_expired_refreshes_transparently_and_purges_stale_idle() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .max_connections(2)
        .build()
        .expect("build");

    // Warm two gen-0 idle connections in the pool.
    let c1 = client.pool.acquire().await.expect("acquire 1");
    let c2 = client.pool.acquire().await.expect("acquire 2");
    assert_eq!(c1.auth_gen(), 0);
    assert_eq!(c2.auth_gen(), 0);
    drop(c1);
    drop(c2);
    assert_eq!(client.pool.idle_len(), 2);

    // Expire on SQL (after idle ping succeeds) so `with_pooled_conn` drives
    // `refresh_and_acquire`, bumps auth_gen, and purges the remaining gen-0 idle conn.
    srv.expire_next_sql.store(true, Ordering::SeqCst);

    let res = client.query("SELECT 1").await.expect("query must recover");
    assert_eq!(res.rows[0][0].as_i64(), Some(1));
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.pool.auth_generation(), 1);
    assert_eq!(client.pool.idle_len(), 1);
    let c3 = client.pool.acquire().await.expect("acquire gen-1");
    assert_eq!(c3.auth_gen(), 1);
}

#[tokio::test]
async fn concurrent_auth_expired_coalesces_refresh() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: Some(std::time::Duration::from_millis(40)),
    });
    let client = Arc::new(
        ConnectionBuilder::new(addr)
            .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
            .max_connections(4)
            .build()
            .expect("build"),
    );

    // Hold 4 gen-0 connections concurrently so all 4 enter the idle queue.
    let (a, b, c, d) = tokio::join!(
        client.pool.acquire(),
        client.pool.acquire(),
        client.pool.acquire(),
        client.pool.acquire(),
    );
    drop((a.unwrap(), b.unwrap(), c.unwrap(), d.unwrap()));
    assert_eq!(client.pool.idle_len(), 4);

    *srv.valid_token.lock().await = "tok-2".into();

    // Fire 4 concurrent queries: all 4 hit AUTH_EXPIRED simultaneously, but refresh runs once.
    let (r1, r2, r3, r4) = tokio::join!(
        client.query("SELECT 1"),
        client.query("SELECT 1"),
        client.query("SELECT 1"),
        client.query("SELECT 1"),
    );
    assert!(r1.is_ok() && r2.is_ok() && r3.is_ok() && r4.is_ok());
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bounded_auth_retry_and_discard_on_exhaustion() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-still-bad".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = NativeClient::new(
        PoolConfig::new(
            addr.clone(),
            AuthMethod::OidcBearer {
                token: String::new(),
                provider: None,
            },
        )
        .with_token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>),
    );

    client.ping().await.expect("initial ping");
    *srv.valid_token.lock().await = "tok-server-only".into();

    let err = client
        .query("SELECT 1")
        .await
        .expect_err("must fail after 1 retry");
    assert_eq!(err.code(), ErrorCode::AUTH_EXPIRED);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.pool.idle_len(), 0);

    // max_auth_retries = 0 performs zero refresh attempts and discards.
    let provider0 = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-server-only".into()),
        next_token: TokioMutex::new("unused".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let mut cfg0 = PoolConfig::new(
        addr,
        AuthMethod::OidcBearer {
            token: String::new(),
            provider: None,
        },
    )
    .with_token_provider(Arc::clone(&provider0) as Arc<dyn TokenProvider>);
    cfg0.max_auth_retries = 0;
    let client0 = NativeClient::new(cfg0);
    client0.ping().await.expect("initial ping");
    *srv.valid_token.lock().await = "tok-moved".into();
    let err0 = client0.query("SELECT 1").await.expect_err("no retry");
    assert_eq!(err0.code(), ErrorCode::AUTH_EXPIRED);
    assert_eq!(provider0.refresh_calls.load(Ordering::SeqCst), 0);
    assert_eq!(client0.pool.idle_len(), 0);
}

#[tokio::test]
async fn commit_rollback_do_not_retry_and_discard_broken_conns() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .build()
        .expect("build");

    client.ping().await.expect("warm conn");
    *srv.valid_token.lock().await = "tok-2".into();

    let err = client.commit().await.expect_err("commit must not retry");
    assert_eq!(err.code(), ErrorCode::AUTH_EXPIRED);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 0);
    assert_eq!(client.pool.idle_len(), 0);

    let err_rb = client
        .rollback()
        .await
        .expect_err("rollback must not retry");
    assert_eq!(err_rb.code(), ErrorCode::AUTH_EXPIRED);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 0);
    assert_eq!(client.pool.idle_len(), 0);

    // Connection-level I/O drop on query retries once and discards broken socket.
    srv.drop_next_sql.store(true, Ordering::SeqCst);
    let res = client
        .query("SELECT 1")
        .await
        .expect("query retries on I/O drop");
    assert_eq!(res.rows[0][0].as_i64(), Some(1));
}

#[tokio::test]
async fn server_storage_error_does_not_retry_or_discard_healthy_conn() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .build()
        .expect("build");

    srv.storage_err_next_sql.store(true, Ordering::SeqCst);
    let err = client
        .query("INSERT INTO t VALUES (1)")
        .await
        .expect_err("storage error must surface without retrying");
    assert!(matches!(err.details(), ErrorDetails::Storage { .. }));
    assert_eq!(srv.sql_calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.pool.idle_len(), 1);
}

#[tokio::test]
async fn cancelled_in_flight_rpc_discards_tainted_connection() {
    let (addr, srv) = spawn_mock_server("tok-1").await;
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .build()
        .expect("build");

    client.ping().await.expect("warm conn");
    assert_eq!(client.pool.idle_len(), 1);

    srv.stall_next_sql.store(true, Ordering::SeqCst);
    let timed_out = tokio::time::timeout(
        std::time::Duration::from_millis(20),
        client.query("SELECT 1"),
    )
    .await;
    assert!(timed_out.is_err(), "query must be cancelled mid-flight");
    assert_eq!(
        client.pool.idle_len(),
        0,
        "cancelled in-flight connection must not return to idle"
    );
}

#[tokio::test]
async fn auth_failed_on_handshake_refreshes_and_coalesces_8_tasks() {
    let (addr, srv) = spawn_mock_server("tok-2").await;
    srv.auth_failed_on_mismatch.store(true, Ordering::SeqCst);
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-1".into()),
        next_token: TokioMutex::new("tok-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: Some(std::time::Duration::from_millis(40)),
    });
    let client = Arc::new(
        ConnectionBuilder::new(addr)
            .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
            .max_connections(8)
            .build()
            .expect("build"),
    );

    let mut handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let c = Arc::clone(&client);
        handles.push(tokio::spawn(async move { c.query("SELECT 1").await }));
    }
    for h in handles {
        let res = h.await.expect("join").expect("query must succeed");
        assert_eq!(res.rows[0][0].as_i64(), Some(1));
    }
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn permanent_auth_failed_stops_after_one_refresh() {
    let (addr, srv) = spawn_mock_server("tok-server-only").await;
    srv.auth_failed_on_mismatch.store(true, Ordering::SeqCst);
    let provider = Arc::new(CountingProvider {
        current: TokioMutex::new("tok-bad-1".into()),
        next_token: TokioMutex::new("tok-bad-2".into()),
        refresh_calls: AtomicUsize::new(0),
        delay: None,
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .build()
        .expect("build");

    let err = client
        .query("SELECT 1")
        .await
        .expect_err("permanent AUTHENTICATION_FAILED must fail after 1 refresh");
    assert_eq!(err.code(), ErrorCode::AUTHENTICATION_FAILED);
    assert_eq!(provider.refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(srv.auth_calls.load(Ordering::SeqCst), 2);
    assert_eq!(client.pool.idle_len(), 0);
}
