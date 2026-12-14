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

use super::*;
use crate::native::builder::ConnectionBuilder;
use crate::native::token_provider::TokenProvider;

struct MockServerState {
    valid_token: TokioMutex<String>,
    drop_next_sql: AtomicBool,
    expire_next_sql: AtomicBool,
    storage_err_next_sql: AtomicBool,
    fail_next_commit: AtomicBool,
    fail_next_rollback: AtomicBool,
    stall_next_sql: AtomicBool,
    auth_failed_on_mismatch: AtomicBool,
    sql_calls: AtomicUsize,
    auth_calls: AtomicUsize,
    next_conn_id: AtomicUsize,
    events: TokioMutex<Vec<(usize, OpCode)>>,
}

async fn spawn_mock_server(initial_token: &str) -> (String, Arc<MockServerState>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let state = Arc::new(MockServerState {
        valid_token: TokioMutex::new(initial_token.to_string()),
        drop_next_sql: AtomicBool::new(false),
        expire_next_sql: AtomicBool::new(false),
        storage_err_next_sql: AtomicBool::new(false),
        fail_next_commit: AtomicBool::new(false),
        fail_next_rollback: AtomicBool::new(false),
        stall_next_sql: AtomicBool::new(false),
        auth_failed_on_mismatch: AtomicBool::new(false),
        sql_calls: AtomicUsize::new(0),
        auth_calls: AtomicUsize::new(0),
        next_conn_id: AtomicUsize::new(0),
        events: TokioMutex::new(Vec::new()),
    });
    let srv_state = Arc::clone(&state);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let st = Arc::clone(&srv_state);
            let conn_id = st.next_conn_id.fetch_add(1, Ordering::SeqCst) + 1;
            tokio::spawn(async move {
                let mut hello = [0u8; HelloFrame::WIRE_SIZE];
                if sock.read_exact(&mut hello).await.is_err() {
                    return;
                }
                let ack = HelloAckFrame {
                    proto_version: 1,
                    capabilities: CAP_STREAMING | CAP_MSGPACK,
                    server_version: "NodeDB/mock".into(),
                    limits: Limits::default(),
                };
                if sock.write_all(&ack.encode()).await.is_err() {
                    return;
                }
                let _ = sock.flush().await;

                let mut conn_token: Option<String> = None;
                let mut session_params: HashMap<String, String> = HashMap::new();
                loop {
                    let mut len_buf = [0u8; FRAME_HEADER_LEN];
                    if sock.read_exact(&mut len_buf).await.is_err() {
                        return;
                    }
                    let len = u32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; len];
                    if sock.read_exact(&mut payload).await.is_err() {
                        return;
                    }
                    let Ok(req) = zerompk::from_msgpack::<NativeRequest>(&payload) else {
                        return;
                    };
                    let fields = match req.fields {
                        RequestFields::Text(f) => f,
                        #[allow(unreachable_patterns)]
                        _ => return,
                    };
                    let active_token = st.valid_token.lock().await.clone();
                    let expired_resp = |seq| {
                        NativeResponse::error_with_code(
                            seq,
                            "28000",
                            "token expired",
                            ErrorCode::AUTH_EXPIRED.0,
                        )
                        .with_error_details(ErrorDetails::AuthExpired)
                    };
                    let resp =
                        match req.op {
                            OpCode::Auth => {
                                st.auth_calls.fetch_add(1, Ordering::SeqCst);
                                let tok = match fields.auth {
                                    Some(AuthMethod::OidcBearer { token, .. }) => token,
                                    _ => String::new(),
                                };
                                if tok == active_token {
                                    conn_token = Some(tok);
                                    NativeResponse::ok(req.seq)
                                } else if st.auth_failed_on_mismatch.load(Ordering::SeqCst) {
                                    NativeResponse::error_with_code(
                                        req.seq,
                                        "28000",
                                        "authentication failed",
                                        ErrorCode::AUTHENTICATION_FAILED.0,
                                    )
                                    .with_error_details(ErrorDetails::AuthenticationFailed)
                                } else {
                                    expired_resp(req.seq)
                                }
                            }
                            _ if conn_token.as_deref() != Some(active_token.as_str()) => {
                                expired_resp(req.seq)
                            }
                            op => {
                                st.events.lock().await.push((conn_id, op));
                                match op {
                                    OpCode::Sql => {
                                        st.sql_calls.fetch_add(1, Ordering::SeqCst);
                                        if st.drop_next_sql.swap(false, Ordering::SeqCst) {
                                            return;
                                        }
                                        if st.stall_next_sql.swap(false, Ordering::SeqCst) {
                                            tokio::time::sleep(std::time::Duration::from_millis(
                                                200,
                                            ))
                                            .await;
                                            return;
                                        }
                                        if st.storage_err_next_sql.swap(false, Ordering::SeqCst) {
                                            NativeResponse::error_with_code(
                                                req.seq,
                                                "XX000",
                                                "disk full",
                                                ErrorCode::STORAGE.0,
                                            )
                                            .with_error_details(ErrorDetails::Storage {
                                                component: "engine".into(),
                                                op: "put".into(),
                                                detail: "disk full".into(),
                                            })
                                        } else if st.expire_next_sql.swap(false, Ordering::SeqCst) {
                                            *st.valid_token.lock().await = "tok-2".into();
                                            expired_resp(req.seq)
                                        } else {
                                            NativeResponse::from_query_result(
                                                req.seq,
                                                QueryResult {
                                                    columns: vec!["ok".into()],
                                                    rows: vec![vec![Value::Integer(1)]],
                                                    rows_affected: 0,
                                                    command: None,
                                                },
                                                0,
                                            )
                                        }
                                    }
                                    OpCode::Commit
                                        if st.fail_next_commit.swap(false, Ordering::SeqCst) =>
                                    {
                                        NativeResponse::error_with_code(
                                            req.seq,
                                            "XX000",
                                            "commit failed",
                                            ErrorCode::STORAGE.0,
                                        )
                                        .with_error_details(ErrorDetails::Storage {
                                            component: "engine".into(),
                                            op: "commit".into(),
                                            detail: "commit failed".into(),
                                        })
                                    }
                                    OpCode::Rollback
                                        if st.fail_next_rollback.swap(false, Ordering::SeqCst) =>
                                    {
                                        NativeResponse::error_with_code(
                                            req.seq,
                                            "XX000",
                                            "rollback failed",
                                            ErrorCode::STORAGE.0,
                                        )
                                        .with_error_details(ErrorDetails::Storage {
                                            component: "engine".into(),
                                            op: "rollback".into(),
                                            detail: "rollback failed".into(),
                                        })
                                    }
                                    OpCode::Set => {
                                        if let (Some(k), Some(v)) = (fields.key, fields.value) {
                                            session_params.insert(k, v);
                                        }
                                        NativeResponse::ok(req.seq)
                                    }
                                    OpCode::Show => {
                                        let val = fields
                                            .key
                                            .as_deref()
                                            .and_then(|k| session_params.get(k))
                                            .cloned()
                                            .unwrap_or_default();
                                        NativeResponse::from_query_result(
                                            req.seq,
                                            QueryResult {
                                                columns: vec!["value".into()],
                                                rows: vec![vec![Value::String(val)]],
                                                rows_affected: 0,
                                                command: None,
                                            },
                                            0,
                                        )
                                    }
                                    _ => NativeResponse::ok(req.seq),
                                }
                            }
                        };
                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let hdr = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&hdr).await.is_err()
                        || sock.write_all(&bytes).await.is_err()
                        || sock.flush().await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (addr, state)
}

struct CountingProvider {
    current: TokioMutex<String>,
    next_token: TokioMutex<String>,
    refresh_calls: AtomicUsize,
    delay: Option<std::time::Duration>,
}

#[async_trait]
impl TokenProvider for CountingProvider {
    async fn token(&self) -> NodeDbResult<String> {
        Ok(self.current.lock().await.clone())
    }
    async fn refresh_token(&self) -> NodeDbResult<String> {
        self.refresh_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(d) = self.delay {
            tokio::time::sleep(d).await;
        }
        let next = self.next_token.lock().await.clone();
        *self.current.lock().await = next.clone();
        Ok(next)
    }
}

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
