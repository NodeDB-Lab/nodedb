// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `FID_REQUEST_AUTH = 99` framing on document, text_search,
//! and graph RPCs, and pool socket isolation on actor auth errors.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbResult};
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::{
    AuthMethod, CAP_MSGPACK, CAP_STREAMING, EdgeWrite, FRAME_HEADER_LEN, HelloAckFrame, HelloFrame,
    Limits, NativeRequest, NativeResponse, OpCode, RequestFields,
};
use nodedb_types::text_search::TextSearchParams;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex as TokioMutex;

use super::core::NativeClient;
use crate::native::builder::ConnectionBuilder;
use crate::native::pool::PoolConfig;
use crate::native::token_provider::TokenProvider;

#[derive(Default)]
struct RecordedFrame {
    op: Option<OpCode>,
    request_auth: Option<String>,
    allowed_ids: Option<Vec<String>>,
    as_of_ms: Option<i64>,
    valid_at_ms: Option<i64>,
    ttl_ms: Option<u64>,
}

struct MockState {
    frames: TokioMutex<Vec<RecordedFrame>>,
    accepts: AtomicUsize,
    fail_next_actor_auth_failed: AtomicBool,
    fail_next_session_auth_expired: AtomicBool,
    drop_next: AtomicBool,
}

struct MockTokenProvider {
    current: TokioMutex<String>,
    refreshes: AtomicUsize,
}

#[async_trait]
impl TokenProvider for MockTokenProvider {
    async fn token(&self) -> NodeDbResult<String> {
        Ok(self.current.lock().await.clone())
    }

    async fn refresh_token(&self) -> NodeDbResult<String> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        let next = "session-tok-2".to_string();
        *self.current.lock().await = next.clone();
        Ok(next)
    }
}

async fn spawn_recording_server() -> (String, Arc<MockState>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let state = Arc::new(MockState {
        frames: TokioMutex::new(Vec::new()),
        accepts: AtomicUsize::new(0),
        fail_next_actor_auth_failed: AtomicBool::new(false),
        fail_next_session_auth_expired: AtomicBool::new(false),
        drop_next: AtomicBool::new(false),
    });
    let srv = Arc::clone(&state);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            srv.accepts.fetch_add(1, Ordering::SeqCst);
            let st = Arc::clone(&srv);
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
                    let is_rpc = !matches!(
                        req.op,
                        OpCode::Auth | OpCode::Ping | OpCode::Set | OpCode::Show
                    );
                    if is_rpc {
                        st.frames.lock().await.push(RecordedFrame {
                            op: Some(req.op),
                            request_auth: fields.request_auth.clone(),
                            allowed_ids: fields.allowed_ids.clone(),
                            as_of_ms: fields.as_of_ms,
                            valid_at_ms: fields.valid_at_ms,
                            ttl_ms: fields.ttl_ms,
                        });

                        if st.drop_next.swap(false, Ordering::SeqCst) {
                            return;
                        }
                    }

                    let resp =
                        if is_rpc && st.fail_next_actor_auth_failed.swap(false, Ordering::SeqCst) {
                            NativeResponse::error_with_code(
                                req.seq,
                                "28000",
                                "actor token expired",
                                ErrorCode::AUTHENTICATION_FAILED.0,
                            )
                            .with_error_details(ErrorDetails::AuthenticationFailed)
                        } else if is_rpc
                            && st
                                .fail_next_session_auth_expired
                                .swap(false, Ordering::SeqCst)
                        {
                            NativeResponse::error_with_code(
                                req.seq,
                                "28000",
                                "session token expired",
                                ErrorCode::AUTH_EXPIRED.0,
                            )
                            .with_error_details(ErrorDetails::AuthExpired)
                        } else if matches!(req.op, OpCode::EdgePutBatch | OpCode::EdgeDeleteBatch) {
                            let mut r = NativeResponse::ok(req.seq);
                            r.rows_affected = Some(1);
                            r
                        } else {
                            NativeResponse::ok(req.seq)
                        };

                    let bytes = zerompk::to_msgpack_vec(&resp).expect("encode resp");
                    let len_hdr = (bytes.len() as u32).to_be_bytes();
                    if sock.write_all(&len_hdr).await.is_err()
                        || sock.write_all(&bytes).await.is_err()
                    {
                        return;
                    }
                    let _ = sock.flush().await;
                }
            });
        }
    });

    (addr, state)
}

#[tokio::test]
async fn text_search_sends_allowed_ids_and_request_auth_and_short_circuits_empty() {
    let (addr, state) = spawn_recording_server().await;
    let client = NativeClient::new(PoolConfig::new(
        &addr,
        AuthMethod::Password {
            username: "pool".into(),
            password: "secret".into(),
        },
    ));

    // Empty allowed_ids must short-circuit with zero server calls.
    let empty = HashSet::new();
    let hits = client
        .text_search_with_request_auth(
            "docs",
            "body",
            "hello",
            5,
            TextSearchParams::default(),
            Some(&empty),
            Some("actor.jwt"),
        )
        .await
        .expect("empty allowed_ids");
    assert!(hits.is_empty());
    assert!(state.frames.lock().await.is_empty());

    let allowed = HashSet::from(["d1".to_string(), "d2".to_string()]);
    let _ = client
        .text_search_with_request_auth(
            "docs",
            "body",
            "hello",
            5,
            TextSearchParams::default(),
            Some(&allowed),
            Some("actor.jwt"),
        )
        .await
        .expect("text_search with allowed_ids");

    let frames = state.frames.lock().await;
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].op, Some(OpCode::TextSearch));
    assert_eq!(frames[0].request_auth.as_deref(), Some("actor.jwt"));
    let mut got_ids = frames[0].allowed_ids.clone().expect("allowed_ids sent");
    got_ids.sort();
    assert_eq!(got_ids, vec!["d1".to_string(), "d2".to_string()]);
}

#[tokio::test]
async fn document_and_graph_edge_ops_forward_request_auth() {
    let (addr, state) = spawn_recording_server().await;
    let client = NativeClient::new(PoolConfig::new(
        &addr,
        AuthMethod::Password {
            username: "pool".into(),
            password: "secret".into(),
        },
    ));
    let tok = Some("actor.a.jwt");

    let _ = client
        .document_get_with_request_auth("docs", "id1", tok)
        .await
        .expect("get");
    let _ = client
        .document_get_with_version_and_request_auth("docs", "id1", tok)
        .await
        .expect("get_versioned");
    client
        .document_put_with_request_auth("docs", Document::new("id1"), tok)
        .await
        .expect("put");
    client
        .document_delete_with_request_auth("docs", "id1", tok)
        .await
        .expect("delete");

    let n1 = NodeId::try_new("n1").expect("node id");
    let n2 = NodeId::try_new("n2").expect("node id");
    let eid = client
        .graph_insert_edge_with_request_auth("g", &n1, &n2, "KNOWS", None, tok)
        .await
        .expect("edge put");
    client
        .graph_delete_edge_with_request_auth("g", &eid, tok)
        .await
        .expect("edge delete");
    let _ = client
        .graph_insert_edges_with_request_auth(
            "g",
            &[EdgeWrite {
                src: n1.clone(),
                dst: n2.clone(),
                label: "KNOWS".into(),
                properties: HashMap::new(),
                edge_id: String::new(),
                valid_from_ms: None,
                valid_until_ms: None,
            }],
            tok,
        )
        .await
        .expect("edge batch put");
    let _ = client
        .graph_delete_edges_with_request_auth(
            "g",
            &[EdgeId::try_first(n1, n2, "KNOWS").expect("eid")],
            tok,
        )
        .await
        .expect("edge batch delete");

    let frames = state.frames.lock().await;
    assert_eq!(frames.len(), 8);
    for f in frames.iter() {
        assert_eq!(f.request_auth.as_deref(), tok);
    }
}

#[tokio::test]
async fn request_auth_actor_28000_preserves_socket_while_session_auth_expired_refreshes() {
    let (addr, state) = spawn_recording_server().await;
    let provider = Arc::new(MockTokenProvider {
        current: TokioMutex::new("session-tok-1".into()),
        refreshes: AtomicUsize::new(0),
    });
    let client = ConnectionBuilder::new(addr)
        .token_provider(Arc::clone(&provider) as Arc<dyn TokenProvider>)
        .max_connections(1)
        .build()
        .expect("build");

    // Warm the pool with one connection.
    let _ = client
        .document_get_with_request_auth("docs", "id1", Some("good.jwt"))
        .await
        .expect("warm");
    assert_eq!(state.accepts.load(Ordering::SeqCst), 1);
    assert_eq!(provider.refreshes.load(Ordering::SeqCst), 0);

    // (a) Actor 28000 (AUTHENTICATION_FAILED) on a request_auth call must
    // preserve the healthy pooled socket without refreshing the pool token.
    state
        .fail_next_actor_auth_failed
        .store(true, Ordering::SeqCst);
    let err = client
        .document_get_with_request_auth("docs", "id1", Some("expired.actor.jwt"))
        .await
        .expect_err("actor 28000 should error");
    assert_eq!(err.code(), ErrorCode::AUTHENTICATION_FAILED);
    assert_eq!(state.accepts.load(Ordering::SeqCst), 1);
    assert_eq!(provider.refreshes.load(Ordering::SeqCst), 0);

    // (b) Session AUTH_EXPIRED on a request_auth call must discard the expired
    // session socket, refresh the pool token, and retry cleanly.
    state
        .fail_next_session_auth_expired
        .store(true, Ordering::SeqCst);
    let _ = client
        .document_get_with_request_auth("docs", "id1", Some("good.jwt"))
        .await
        .expect("session AUTH_EXPIRED should refresh and retry");
    assert_eq!(provider.refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(state.accepts.load(Ordering::SeqCst), 2);

    // A genuinely dropped socket must discard and reconnect once.
    state.drop_next.store(true, Ordering::SeqCst);
    let _ = client
        .document_get_with_request_auth("docs", "id1", Some("good.jwt"))
        .await
        .expect("reconnect after drop");
    assert_eq!(state.accepts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn point_get_as_of_and_kv_point_rpcs_frame_request_auth_and_fields() {
    let (addr, state) = spawn_recording_server().await;
    let client = NativeClient::new(PoolConfig::new(
        &addr,
        AuthMethod::Password {
            username: "pool".into(),
            password: "secret".into(),
        },
    ));
    let jwt = "actor.jwt.641";

    let _ = client
        .document_get_as_of_with_request_auth(
            "bi_docs",
            "d1",
            Some(1_700_000_000_000),
            Some(1_700_000_050_000),
            Some(jwt),
        )
        .await
        .expect("document_get_as_of");

    let _ = client
        .kv_get_with_request_auth("kv_coll", "k1", Some(jwt))
        .await
        .expect("kv_get");

    let mut map = HashMap::new();
    map.insert(
        "owner".to_string(),
        nodedb_types::Value::String("alice".into()),
    );
    client
        .kv_put_with_request_auth(
            "kv_coll",
            "k1",
            nodedb_types::Value::Object(map),
            Some(5_000),
            Some(jwt),
        )
        .await
        .expect("kv_put");

    client
        .kv_del_with_request_auth("kv_coll", "k1", Some(jwt))
        .await
        .expect("kv_del");

    let frames = state.frames.lock().await;
    assert_eq!(frames.len(), 4);

    assert_eq!(frames[0].op, Some(OpCode::PointGetAsOf));
    assert_eq!(frames[0].request_auth.as_deref(), Some(jwt));
    assert_eq!(frames[0].as_of_ms, Some(1_700_000_000_000));
    assert_eq!(frames[0].valid_at_ms, Some(1_700_000_050_000));

    assert_eq!(frames[1].op, Some(OpCode::KvGet));
    assert_eq!(frames[1].request_auth.as_deref(), Some(jwt));

    assert_eq!(frames[2].op, Some(OpCode::KvPut));
    assert_eq!(frames[2].request_auth.as_deref(), Some(jwt));
    assert_eq!(frames[2].ttl_ms, Some(5_000));

    assert_eq!(frames[3].op, Some(OpCode::KvDel));
    assert_eq!(frames[3].request_auth.as_deref(), Some(jwt));
}
