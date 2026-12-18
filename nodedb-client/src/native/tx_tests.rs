// SPDX-License-Identifier: Apache-2.0

//! Unit tests for pinned `NativeTx` and `execute_sql_with_request_auth`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbResult};
use nodedb_types::protocol::{
    AuthMethod, CAP_MSGPACK, CAP_STREAMING, FRAME_HEADER_LEN, HelloAckFrame, HelloFrame, Limits,
    NativeRequest, NativeResponse, OpCode, RequestFields, TextFields,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex as TokioMutex;

use super::*;
use crate::native::pool::PoolConfig;
use crate::native::token_provider::TokenProvider;

struct RecordedFrame {
    op: OpCode,
    request_auth: Option<String>,
}

struct MockTxServer {
    connections_accepted: AtomicUsize,
    frames: TokioMutex<Vec<RecordedFrame>>,
    reject_next_request_auth: AtomicBool,
    expire_next_session: AtomicBool,
}

async fn spawn_mock_tx_server() -> (String, Arc<MockTxServer>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let state = Arc::new(MockTxServer {
        connections_accepted: AtomicUsize::new(0),
        frames: TokioMutex::new(Vec::new()),
        reject_next_request_auth: AtomicBool::new(false),
        expire_next_session: AtomicBool::new(false),
    });
    let srv = Arc::clone(&state);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let st = Arc::clone(&srv);
            st.connections_accepted.fetch_add(1, Ordering::SeqCst);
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
                    if req.op != OpCode::Auth {
                        st.frames.lock().await.push(RecordedFrame {
                            op: req.op,
                            request_auth: fields.request_auth.clone(),
                        });
                    }
                    let resp = match req.op {
                        OpCode::Auth => NativeResponse::ok(req.seq),
                        OpCode::Begin | OpCode::Commit | OpCode::Rollback => {
                            NativeResponse::ok(req.seq)
                        }
                        OpCode::Sql => {
                            if st.expire_next_session.swap(false, Ordering::SeqCst) {
                                NativeResponse::error_with_code(
                                    req.seq,
                                    "28000",
                                    "session token expired",
                                    ErrorCode::AUTH_EXPIRED.0,
                                )
                                .with_error_details(ErrorDetails::AuthExpired)
                            } else if st.reject_next_request_auth.swap(false, Ordering::SeqCst) {
                                NativeResponse::error_with_code(
                                    req.seq,
                                    "28000",
                                    "invalid request_auth assertion",
                                    ErrorCode::AUTHENTICATION_FAILED.0,
                                )
                            } else {
                                NativeResponse::ok(req.seq)
                            }
                        }
                        _ => NativeResponse::ok(req.seq),
                    };
                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let header = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&header).await.is_err() {
                        return;
                    }
                    if sock.write_all(&bytes).await.is_err() {
                        return;
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    (addr, state)
}

struct StaticTokenProvider {
    refreshes: AtomicUsize,
}

#[async_trait]
impl TokenProvider for StaticTokenProvider {
    async fn token(&self) -> NodeDbResult<String> {
        Ok("pool-tok-1".into())
    }

    async fn refresh_token(&self) -> NodeDbResult<String> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        Ok("pool-tok-2".into())
    }
}

#[test]
fn text_fields_request_auth_framing() {
    let tf = TextFields {
        sql: Some("SELECT 1".to_string()),
        request_auth: Some("es256.jwt.token".to_string()),
        ..Default::default()
    };
    let bytes = zerompk::to_msgpack_vec(&tf).expect("encode TextFields");
    let decoded: TextFields = zerompk::from_msgpack(&bytes).expect("decode TextFields");
    assert_eq!(decoded.sql.as_deref(), Some("SELECT 1"));
    assert_eq!(decoded.request_auth.as_deref(), Some("es256.jwt.token"));
}

#[tokio::test]
async fn unfinished_native_tx_drop_discards_socket_while_commit_reuses_it() {
    let (addr, srv) = spawn_mock_tx_server().await;
    let client = NativeClient::connect_as(
        &addr,
        AuthMethod::Password {
            username: "pool_anon".into(),
            password: "pw".into(),
        },
    );

    // 1. Committed tx propagates request_auth to Begin, Sql, and Commit and
    //    returns its clean socket to the pool.
    let mut tx = client
        .begin_tx_with_auth(Some("req-tok-A"))
        .await
        .expect("begin_tx_with_auth");
    tx.execute_sql("SELECT 1", &[]).await.expect("tx sql");
    tx.commit().await.expect("tx commit");
    assert_eq!(srv.connections_accepted.load(Ordering::SeqCst), 1);

    let frames = srv.frames.lock().await;
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].op, OpCode::Begin);
    assert_eq!(frames[0].request_auth.as_deref(), Some("req-tok-A"));
    assert_eq!(frames[1].op, OpCode::Sql);
    assert_eq!(frames[1].request_auth.as_deref(), Some("req-tok-A"));
    assert_eq!(frames[2].op, OpCode::Commit);
    assert_eq!(frames[2].request_auth.as_deref(), Some("req-tok-A"));
    drop(frames);

    // 2. Dropping an unfinished NativeTx discards the socket so the next
    //    operation must open a fresh TCP connection (count increases 1 -> 2).
    {
        let mut abandoned = client.begin_tx().await.expect("begin_tx");
        assert_eq!(srv.connections_accepted.load(Ordering::SeqCst), 1);
        abandoned
            .execute_sql("SELECT 2", &[])
            .await
            .expect("abandoned sql");
    }
    client.query("SELECT 3").await.expect("post-drop query");
    assert_eq!(
        srv.connections_accepted.load(Ordering::SeqCst),
        2,
        "dropped unfinished NativeTx must discard its socket instead of returning it to pool"
    );
}

#[tokio::test]
async fn execute_sql_with_request_auth_preserves_socket_on_28000_and_recovers_on_auth_expired() {
    let (addr, srv) = spawn_mock_tx_server().await;
    let provider = Arc::new(StaticTokenProvider {
        refreshes: AtomicUsize::new(0),
    });
    let cfg = PoolConfig::new(
        &addr,
        AuthMethod::OidcBearer {
            token: "pool-tok-1".into(),
            provider: None,
        },
    )
    .with_token_provider(provider.clone());
    let client = NativeClient::new(cfg);

    // Per-request 28000 (AUTH_FAILED) returns Err without discarding the socket.
    srv.reject_next_request_auth.store(true, Ordering::SeqCst);
    let err = client
        .execute_sql_with_request_auth("SELECT 1", &[], Some("bad-req-jwt"))
        .await
        .expect_err("per-request rejection must fail");
    assert_eq!(err.code(), ErrorCode::AUTHENTICATION_FAILED);
    assert_eq!(srv.connections_accepted.load(Ordering::SeqCst), 1);
    assert_eq!(provider.refreshes.load(Ordering::SeqCst), 0);

    // Subsequent call reuses the exact same healthy socket.
    client
        .execute_sql_with_request_auth("SELECT 1", &[], Some("good-req-jwt"))
        .await
        .expect("healthy socket reused");
    assert_eq!(srv.connections_accepted.load(Ordering::SeqCst), 1);

    // Pool handshake AUTH_EXPIRED discards & refreshes via TokenProvider and retries.
    srv.expire_next_session.store(true, Ordering::SeqCst);
    client
        .execute_sql_with_request_auth("SELECT 1", &[], Some("good-req-jwt"))
        .await
        .expect("pool AUTH_EXPIRED must refresh and succeed");
    assert_eq!(provider.refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(srv.connections_accepted.load(Ordering::SeqCst), 2);
}
