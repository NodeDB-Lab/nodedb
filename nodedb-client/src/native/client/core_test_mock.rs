// SPDX-License-Identifier: Apache-2.0

//! A mock native server and token provider for the client tests.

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
use crate::native::token_provider::TokenProvider;

pub(super) struct MockServerState {
    pub(super) valid_token: TokioMutex<String>,
    pub(super) drop_next_sql: AtomicBool,
    pub(super) expire_next_sql: AtomicBool,
    pub(super) storage_err_next_sql: AtomicBool,
    pub(super) fail_next_commit: AtomicBool,
    pub(super) fail_next_rollback: AtomicBool,
    pub(super) stall_next_sql: AtomicBool,
    pub(super) auth_failed_on_mismatch: AtomicBool,
    pub(super) sql_calls: AtomicUsize,
    pub(super) auth_calls: AtomicUsize,
    pub(super) next_conn_id: AtomicUsize,
    pub(super) events: TokioMutex<Vec<(usize, OpCode)>>,
}

pub(super) async fn spawn_mock_server(initial_token: &str) -> (String, Arc<MockServerState>) {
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

pub(super) struct CountingProvider {
    pub(super) current: TokioMutex<String>,
    pub(super) next_token: TokioMutex<String>,
    pub(super) refresh_calls: AtomicUsize,
    pub(super) delay: Option<std::time::Duration>,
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
