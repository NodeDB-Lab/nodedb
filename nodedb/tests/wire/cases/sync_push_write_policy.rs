// SPDX-License-Identifier: BUSL-1.1

//! Sync push write-policy enforcement across engines: write RLS and fenced
//! permission trees.
//!
//! Every sync push (`ColumnarInsert`, `ColumnarDelete`, `KvPush`, `VectorInsert`,
//! `VectorDelete`, `FtsIndex`, `FtsDelete`, `SpatialInsert`, `SpatialDelete`) must
//! pass write RLS and fenced permission-tree checks identically to SQL:
//! - a policy or tree denial consumes the producer's sequence number with
//!   `AckStatus::Rejected` and `PermissionDenied`, leaving the stream usable;
//! - granting or revoking tree access takes effect immediately on the next
//!   pushed frame via `auth_fence::permission_view`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb::control::server::sync::listener::{SyncListenerConfig, start_sync_listener};
use nodedb::control::shutdown::{ShutdownBus, ShutdownHandle, ShutdownWatch};
use nodedb_test_support::jwks_fixture::{JwksFixture, loopback_egress, now_secs};
use nodedb_test_support::pgwire_harness::TestServer;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{
    AckStatus, ColumnarDeleteAckMsg, ColumnarDeleteMsg, ColumnarDeleteOp, ColumnarInsertAckMsg,
    ColumnarInsertMsg, FtsDeleteAckMsg, FtsDeleteMsg, FtsIndexAckMsg, FtsIndexMsg, HandshakeAckMsg,
    HandshakeMsg, KvPushAckMsg, KvPushMsg, KvPushOp, SpatialDeleteAckMsg, SpatialDeleteMsg,
    SpatialInsertAckMsg, SpatialInsertMsg, SyncFrame, SyncMessageType, VectorDeleteAckMsg,
    VectorDeleteMsg, VectorInsertAckMsg, VectorInsertMsg,
};
use nodedb_types::value::Value;

const TENANT: u64 = 1;
const ISSUER: &str = "https://sync-write-policy.example/";
const AUDIENCE: &str = "nodedb-sync";
const PUSH_WAIT: Duration = Duration::from_secs(10);

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct SyncHarness {
    server: TestServer,
    fixture: JwksFixture,
    addr: SocketAddr,
    _shutdown_handle: ShutdownHandle,
}

impl SyncHarness {
    async fn start() -> Self {
        let fixture = JwksFixture::spawn().await;
        let auth = fixture.auth_config(ISSUER, AUDIENCE, TENANT);
        let registry = JwksRegistry::init(auth, loopback_egress())
            .await
            .expect("JWKS registry must initialize");
        let server = TestServer::start_with_jwks(Arc::new(registry)).await;
        let config = SyncListenerConfig {
            listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            ..Default::default()
        };
        let (shutdown_bus, shutdown_handle) = ShutdownBus::new(Arc::new(ShutdownWatch::new()));
        let listener_state =
            start_sync_listener(config, Some(Arc::clone(&server.shared)), shutdown_bus)
                .await
                .expect("start sync listener");
        Self {
            server,
            fixture,
            addr: listener_state.config.listen_addr,
            _shutdown_handle: shutdown_handle,
        }
    }

    async fn exec(&self, sql: &str) {
        self.server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    fn token(&self, subject: &str, roles: &[&str]) -> String {
        let now = now_secs();
        self.fixture.mint(&serde_json::json!({
            "iss": ISSUER,
            "aud": AUDIENCE,
            "sub": subject,
            "roles": roles,
            "iat": now,
            "exp": now + 600,
        }))
    }

    async fn lite_session(&self, subject: &str, roles: &[&str], lite_id: &str) -> Ws {
        let (mut ws, _resp) = tokio_tungstenite::connect_async(format!("ws://{}", self.addr))
            .await
            .expect("sync websocket connect");
        let msg = HandshakeMsg {
            jwt_token: self.token(subject, roles),
            vector_clock: HashMap::new(),
            subscribed_shapes: Vec::new(),
            client_version: "sync-write-policy-test".into(),
            lite_id: lite_id.into(),
            epoch: 1,
            wire_version: nodedb_types::sync::wire::SYNC_WIRE_VERSION,
            last_server_watermark: 0,
        };
        send(&mut ws, SyncMessageType::Handshake, &msg).await;
        let frame = next_of(&mut ws, SyncMessageType::HandshakeAck)
            .await
            .expect("handshake must be answered");
        let ack: HandshakeAckMsg = frame.decode_body().expect("handshake ack decodes");
        assert!(ack.success, "handshake rejected: {:?}", ack.error);
        assert_ne!(ack.producer_id, 0);
        ws
    }
}

async fn send<T: zerompk::ToMessagePack>(ws: &mut Ws, msg_type: SyncMessageType, body: &T) {
    let frame = SyncFrame::try_encode(msg_type, body).expect("frame encodes");
    ws.send(Message::Binary(frame.to_bytes().into()))
        .await
        .expect("frame send");
}

async fn next_of(ws: &mut Ws, msg_type: SyncMessageType) -> Option<SyncFrame> {
    let deadline = tokio::time::Instant::now() + PUSH_WAIT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(Message::Binary(bytes)))) => {
                if let Some(frame) = SyncFrame::from_bytes(&bytes)
                    && frame.msg_type == msg_type
                {
                    return Some(frame);
                }
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(_))) | Ok(None) | Err(_) => return None,
        }
    }
}

async fn send_and_decode<Req: zerompk::ToMessagePack, Ack: for<'a> zerompk::FromMessagePack<'a>>(
    ws: &mut Ws,
    req_ty: SyncMessageType,
    ack_ty: SyncMessageType,
    msg: &Req,
    seq: u64,
) -> Ack {
    send(ws, req_ty, msg).await;
    next_of(ws, ack_ty)
        .await
        .unwrap_or_else(|| panic!("push seq {seq} got no ack: session closed or stalled"))
        .decode_body()
        .expect("ack decodes")
}

fn assert_rejected(
    status: &AckStatus,
    reject_reason: &Option<String>,
    applied_seq: u64,
    expected_seq: u64,
    label: &str,
) {
    let denied = ViolationType::PermissionDenied.to_string();
    assert!(
        matches!(status, AckStatus::Rejected { reason } if *reason == denied),
        "{label}: expected PermissionDenied reject, got status={status:?} reason={reject_reason:?}"
    );
    assert_eq!(reject_reason.as_deref(), Some(denied.as_str()), "{label}");
    assert_eq!(applied_seq, expected_seq, "{label}: must consume seq");
}

fn assert_applied(status: &AckStatus, applied_seq: u64, expected_seq: u64, label: &str) {
    assert_eq!(*status, AckStatus::Applied, "{label}: expected Applied");
    assert_eq!(applied_seq, expected_seq, "{label}: applied_seq mismatch");
}

fn kv_row_bytes(key: &str, owner: &str, v: i64) -> Vec<u8> {
    let row = Value::Object(HashMap::from([
        ("key".to_string(), Value::String(key.to_string())),
        ("owner".to_string(), Value::String(owner.to_string())),
        ("v".to_string(), Value::Integer(v)),
    ]));
    nodedb_types::value_to_msgpack(&row).expect("encode kv row")
}

async fn push_col_insert(
    ws: &mut Ws,
    collection: &str,
    id: i64,
    owner: &str,
    v: i64,
    seq: u64,
) -> ColumnarInsertAckMsg {
    let row = vec![
        Value::Integer(id),
        Value::String(owner.into()),
        Value::Integer(v),
    ];
    send_and_decode(
        ws,
        SyncMessageType::ColumnarInsert,
        SyncMessageType::ColumnarInsertAck,
        &ColumnarInsertMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            rows: vec![zerompk::to_msgpack_vec(&row).expect("encode row")],
            batch_id: seq,
            schema_bytes: Vec::new(),
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_kv(ws: &mut Ws, collection: &str, key: &str, op: KvPushOp, seq: u64) -> KvPushAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::KvPush,
        SyncMessageType::KvPushAck,
        &KvPushMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            key: key.as_bytes().to_vec(),
            op,
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_vec_insert(ws: &mut Ws, collection: &str, id: &str, seq: u64) -> VectorInsertAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::VectorInsert,
        SyncMessageType::VectorInsertAck,
        &VectorInsertMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            id: id.into(),
            vector: vec![1.0, 2.0, 3.0, 4.0],
            dim: 4,
            field_name: "emb".into(),
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_vec_delete(ws: &mut Ws, collection: &str, id: &str, seq: u64) -> VectorDeleteAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::VectorDelete,
        SyncMessageType::VectorDeleteAck,
        &VectorDeleteMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            id: id.into(),
            field_name: "emb".into(),
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_fts_index(ws: &mut Ws, collection: &str, doc_id: &str, seq: u64) -> FtsIndexAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::FtsIndex,
        SyncMessageType::FtsIndexAck,
        &FtsIndexMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            doc_id: doc_id.into(),
            fields: vec![("body".into(), "policy content".into())],
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_fts_delete(ws: &mut Ws, collection: &str, doc_id: &str, seq: u64) -> FtsDeleteAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::FtsDelete,
        SyncMessageType::FtsDeleteAck,
        &FtsDeleteMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            doc_id: doc_id.into(),
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_sp_insert(
    ws: &mut Ws,
    collection: &str,
    doc_id: &str,
    geom: Vec<u8>,
    seq: u64,
) -> SpatialInsertAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::SpatialInsert,
        SyncMessageType::SpatialInsertAck,
        &SpatialInsertMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            field: "loc".into(),
            doc_id: doc_id.into(),
            geometry_bytes: geom,
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn push_sp_delete(
    ws: &mut Ws,
    collection: &str,
    doc_id: &str,
    seq: u64,
) -> SpatialDeleteAckMsg {
    send_and_decode(
        ws,
        SyncMessageType::SpatialDelete,
        SyncMessageType::SpatialDeleteAck,
        &SpatialDeleteMsg {
            lite_id: "lite-policy".into(),
            collection: collection.into(),
            field: "loc".into(),
            doc_id: doc_id.into(),
            batch_id: seq,
            producer_id: 0,
            epoch: 0,
            seq,
        },
        seq,
    )
    .await
}

async fn assert_overlay_inserts_rejected(
    ws: &mut Ws,
    collection: &str,
    geom: &[u8],
    seq: u64,
    phase: &str,
) {
    let v = push_vec_insert(ws, collection, "d_vec", seq).await;
    assert_rejected(
        &v.status,
        &v.reject_reason,
        v.applied_seq,
        seq,
        &format!("vec {phase}"),
    );
    assert!(!v.accepted);

    let f = push_fts_index(ws, collection, "d_fts", seq).await;
    assert_rejected(
        &f.status,
        &f.reject_reason,
        f.applied_seq,
        seq,
        &format!("fts {phase}"),
    );
    assert!(!f.accepted);

    let s = push_sp_insert(ws, collection, "d_sp", geom.to_vec(), seq).await;
    assert_rejected(
        &s.status,
        &s.reject_reason,
        s.applied_seq,
        seq,
        &format!("spatial {phase}"),
    );
    assert!(!s.accepted);
}

async fn assert_overlay_deletes_rejected(ws: &mut Ws, collection: &str, seq: u64, phase: &str) {
    let v = push_vec_delete(ws, collection, "d_vec", seq).await;
    assert_rejected(
        &v.status,
        &v.reject_reason,
        v.applied_seq,
        seq,
        &format!("vec del {phase}"),
    );

    let f = push_fts_delete(ws, collection, "d_fts", seq).await;
    assert_rejected(
        &f.status,
        &f.reject_reason,
        f.applied_seq,
        seq,
        &format!("fts del {phase}"),
    );

    let s = push_sp_delete(ws, collection, "d_sp", seq).await;
    assert_rejected(
        &s.status,
        &s.reject_reason,
        s.applied_seq,
        seq,
        &format!("spatial del {phase}"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_pushes_enforce_write_rls_across_engines() {
    let h = SyncHarness::start().await;

    for sql in [
        "CREATE COLLECTION wpol_col (id INT PRIMARY KEY, owner TEXT, v INT) \
         WITH (engine='columnar')",
        "CREATE RLS POLICY wpol_col_w ON wpol_col FOR WRITE USING (owner = $auth.username)",
        "CREATE COLLECTION wpol_kv (key STRING PRIMARY KEY, owner STRING, v INT) WITH (engine='kv')",
        "INSERT INTO wpol_kv (key, owner, v) VALUES \
         ('k_mine', 'writer', 10), ('k_other', 'other', 20)",
        "CREATE RLS POLICY wpol_kv_w ON wpol_kv FOR WRITE USING (owner = $auth.username)",
        "CREATE COLLECTION wpol_doc (id TEXT PRIMARY KEY, owner TEXT, body TEXT, loc TEXT, emb FLOAT[])",
        "CREATE VECTOR INDEX wpol_vec_idx ON wpol_doc (emb) METRIC cosine DIM 4",
        "CREATE FULLTEXT INDEX wpol_fts_idx ON wpol_doc (body)",
        "CREATE SPATIAL INDEX wpol_sp_idx ON wpol_doc (loc) USING RTREE",
        "CREATE RLS POLICY wpol_doc_w ON wpol_doc FOR WRITE USING (owner = $auth.username)",
    ] {
        h.exec(sql).await;
    }

    let mut ws = h
        .lite_session("writer", &["readwrite"], "lite-wpol-1")
        .await;

    let bad_col = push_col_insert(&mut ws, "wpol_col", 1, "intruder", 55, 1).await;
    assert_rejected(
        &bad_col.status,
        &bad_col.reject_reason,
        bad_col.applied_seq,
        1,
        "columnar bad insert",
    );
    assert_eq!(bad_col.accepted, 0);

    let good_col = push_col_insert(&mut ws, "wpol_col", 2, "writer", 77, 2).await;
    assert_applied(
        &good_col.status,
        good_col.applied_seq,
        2,
        "columnar good insert",
    );
    assert_eq!(good_col.accepted, 1);

    let trunc: ColumnarDeleteAckMsg = send_and_decode(
        &mut ws,
        SyncMessageType::ColumnarDelete,
        SyncMessageType::ColumnarDeleteAck,
        &ColumnarDeleteMsg {
            lite_id: "lite-policy".into(),
            collection: "wpol_col".into(),
            op: ColumnarDeleteOp::Truncate {
                erase_history: false,
            },
            batch_id: 3,
            producer_id: 0,
            epoch: 0,
            seq: 3,
        },
        3,
    )
    .await;
    assert_rejected(
        &trunc.status,
        &trunc.reject_reason,
        trunc.applied_seq,
        3,
        "columnar truncate write RLS",
    );
    let col_rows = h
        .server
        .query_rows("SELECT id, owner, v FROM wpol_col ORDER BY id")
        .await
        .expect("query wpol_col");
    assert_eq!(col_rows, vec![vec!["2", "writer", "77"]]);

    let bad_put = push_kv(
        &mut ws,
        "wpol_kv",
        "k_bad",
        KvPushOp::Put {
            row: kv_row_bytes("k_bad", "other", 1),
            expire_at_ms: 0,
        },
        1,
    )
    .await;
    assert_rejected(
        &bad_put.status,
        &bad_put.reject_reason,
        bad_put.applied_seq,
        1,
        "kv bad put",
    );
    assert!(!bad_put.accepted);

    let bad_del = push_kv(&mut ws, "wpol_kv", "k_other", KvPushOp::Delete, 2).await;
    assert!(
        matches!(bad_del.status, AckStatus::Rejected { .. }),
        "kv bad delete must be rejected under write RLS, got {:?}",
        bad_del.status
    );
    assert_eq!(bad_del.applied_seq, 2, "kv bad delete must consume seq");
    assert!(!bad_del.accepted);

    let good_put = push_kv(
        &mut ws,
        "wpol_kv",
        "k_good",
        KvPushOp::Put {
            row: kv_row_bytes("k_good", "writer", 30),
            expire_at_ms: 0,
        },
        3,
    )
    .await;
    assert_applied(&good_put.status, good_put.applied_seq, 3, "kv good put");
    assert!(good_put.accepted);

    let good_del = push_kv(&mut ws, "wpol_kv", "k_mine", KvPushOp::Delete, 4).await;
    assert!(
        matches!(good_del.status, AckStatus::Rejected { .. }),
        "kv sync delete under write RLS fails closed, got {:?}",
        good_del.status
    );
    assert_eq!(good_del.applied_seq, 4, "kv delete must consume seq");
    assert!(!good_del.accepted);

    let kv_rows = h
        .server
        .query_rows("SELECT key, owner FROM wpol_kv ORDER BY key")
        .await
        .expect("query wpol_kv");
    assert_eq!(
        kv_rows,
        vec![
            vec!["k_good", "writer"],
            vec!["k_mine", "writer"],
            vec!["k_other", "other"],
        ]
    );

    let geom = zerompk::to_msgpack_vec(&SridGeometry::wgs84(Geometry::point(1.0, 2.0)))
        .expect("encode geometry");
    assert_overlay_inserts_rejected(&mut ws, "wpol_doc", &geom, 1, "write RLS").await;
    assert_overlay_deletes_rejected(&mut ws, "wpol_doc", 2, "write RLS").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_pushes_enforce_fenced_permission_tree_levels_and_live_updates() {
    let h = SyncHarness::start().await;

    for sql in [
        "CREATE COLLECTION pt_sync_doc (id TEXT PRIMARY KEY, body TEXT, loc TEXT, emb FLOAT[])",
        "CREATE VECTOR INDEX pt_vec_idx ON pt_sync_doc (emb) METRIC cosine DIM 4",
        "CREATE FULLTEXT INDEX pt_fts_idx ON pt_sync_doc (body)",
        "CREATE SPATIAL INDEX pt_sp_idx ON pt_sync_doc (loc) USING RTREE",
        "CREATE COLLECTION pt_sync_grants",
        "ALTER COLLECTION pt_sync_doc SET PERMISSION_TREE = '{\
            \"resource_column\":\"id\",\
            \"graph_index\":\"pt_sync_tree\",\
            \"permission_table\":\"pt_sync_grants\"\
         }'",
        "CREATE ROLE pt_sync_role",
    ] {
        h.exec(sql).await;
    }

    let mut ws = h
        .lite_session("pt-sync-user", &["readwrite", "pt_sync_role"], "lite-pt-1")
        .await;
    let geom = zerompk::to_msgpack_vec(&SridGeometry::wgs84(Geometry::point(10.0, 20.0)))
        .expect("encode geometry");

    // seq 1: No grant -> all 3 inserts rejected.
    assert_overlay_inserts_rejected(&mut ws, "pt_sync_doc", &geom, 1, "no grant").await;

    // seq 2: Viewer grant (< editor write level) -> all 3 inserts still rejected.
    h.exec(
        "INSERT INTO pt_sync_grants (resource_id, grantee, level, inherited) \
         VALUES ('d_vec', 'pt_sync_role', 'viewer', false)",
    )
    .await;
    assert_overlay_inserts_rejected(&mut ws, "pt_sync_doc", &geom, 2, "viewer grant").await;

    // seq 3: Upgrade to editor -> all 3 inserts accepted immediately.
    h.exec("DELETE FROM pt_sync_grants WHERE resource_id = 'd_vec' AND grantee = 'pt_sync_role'")
        .await;
    h.exec(
        "INSERT INTO pt_sync_grants (resource_id, grantee, level, inherited) \
         VALUES ('d_vec', 'pt_sync_role', 'editor', false)",
    )
    .await;

    let v = push_vec_insert(&mut ws, "pt_sync_doc", "d_vec", 3).await;
    assert_applied(&v.status, v.applied_seq, 3, "vec insert editor");
    assert!(v.accepted);

    let f = push_fts_index(&mut ws, "pt_sync_doc", "d_fts", 3).await;
    assert_applied(&f.status, f.applied_seq, 3, "fts index editor");
    assert!(f.accepted);

    let s = push_sp_insert(&mut ws, "pt_sync_doc", "d_sp", geom.clone(), 3).await;
    assert_applied(&s.status, s.applied_seq, 3, "spatial insert editor");
    assert!(s.accepted);

    // seq 4: Delete under editor (< owner delete level) -> all 3 deletes rejected.
    assert_overlay_deletes_rejected(&mut ws, "pt_sync_doc", 4, "editor level").await;

    // seq 5: Upgrade to owner -> all 3 deletes succeed immediately.
    h.exec("DELETE FROM pt_sync_grants WHERE resource_id = 'd_vec' AND grantee = 'pt_sync_role'")
        .await;
    h.exec(
        "INSERT INTO pt_sync_grants (resource_id, grantee, level, inherited) \
         VALUES ('d_vec', 'pt_sync_role', 'owner', false)",
    )
    .await;

    let v = push_vec_delete(&mut ws, "pt_sync_doc", "d_vec", 5).await;
    assert_applied(&v.status, v.applied_seq, 5, "vec delete owner");

    let f = push_fts_delete(&mut ws, "pt_sync_doc", "d_fts", 5).await;
    assert_applied(&f.status, f.applied_seq, 5, "fts delete owner");

    let s = push_sp_delete(&mut ws, "pt_sync_doc", "d_sp", 5).await;
    assert_applied(&s.status, s.applied_seq, 5, "spatial delete owner");

    // seq 6: Revoke grant -> subsequent inserts are rejected immediately.
    h.exec("DELETE FROM pt_sync_grants WHERE resource_id = 'd_vec' AND grantee = 'pt_sync_role'")
        .await;
    assert_overlay_inserts_rejected(&mut ws, "pt_sync_doc", &geom, 6, "revoked").await;
}
