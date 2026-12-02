// SPDX-License-Identifier: BUSL-1.1

//! A sequenced push the Control Plane refuses for a missing grant or a
//! missing collection.
//!
//! The refusal comes before any of the push reaches a core. Origin still
//! consumes the push's sequence, so the producer's stream moves on:
//!
//! 1. The push gets the engine's reject ack, with a permission-denied reason
//!    and `applied_seq` at the refused sequence.
//! 2. The session stays open.
//! 3. The next push of the stream, one sequence on, gets an answer of its
//!    own, not a gap at the refused sequence.
//!
//! A push to a collection the server does not hold takes the same path, with
//! a collection-not-found reason.

use nodedb_query::msgpack_scan::kv_row_msgpack;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{
    AckStatus, ColumnarInsertAckMsg, ColumnarInsertMsg, KvPushAckMsg, KvPushMsg, KvPushOp,
    SyncMessageType,
};
use nodedb_types::value::Value;

use super::sync_push_support::{Harness, Ws, next_of, send};

/// The reason a permission-denied refusal reports.
fn permission_denied() -> String {
    ViolationType::PermissionDenied.to_string()
}

/// A session of a Lite producer whose role reads `collection` and writes
/// nothing.
async fn reader_session(h: &Harness, collection: &str, role: &str, lite_id: &str) -> Ws {
    h.exec(&format!("CREATE ROLE {role}")).await;
    h.exec(&format!("GRANT READ ON {collection} TO {role}"))
        .await;
    let (ws, ack) = h.lite_session(lite_id, &[role], lite_id, 1).await;
    assert_ne!(
        ack.producer_id, 0,
        "a Lite handshake registers a producer, so the gate sequences its pushes"
    );
    ws
}

fn columnar_insert(collection: &str, seq: u64) -> ColumnarInsertMsg {
    let row = vec![Value::Integer(seq as i64), Value::Float(1.0)];
    ColumnarInsertMsg {
        lite_id: "refuse-columnar".into(),
        collection: collection.into(),
        rows: vec![zerompk::to_msgpack_vec(&row).expect("encode row")],
        batch_id: seq,
        schema_bytes: Vec::new(),
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

async fn columnar_ack(ws: &mut Ws, msg: &ColumnarInsertMsg) -> ColumnarInsertAckMsg {
    send(ws, SyncMessageType::ColumnarInsert, msg).await;
    next_of(ws, SyncMessageType::ColumnarInsertAck)
        .await
        .unwrap_or_else(|| {
            panic!(
                "push seq {} got no ack: the session closed or stalled",
                msg.seq
            )
        })
        .decode_body()
        .expect("columnar ack decodes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columnar_push_without_a_write_grant_is_rejected_and_its_stream_moves_on() {
    let h = Harness::start().await;
    h.exec(
        "CREATE COLLECTION refuse_columnar (id INT PRIMARY KEY, v FLOAT) \
         WITH (engine='columnar')",
    )
    .await;
    let mut ws = reader_session(
        &h,
        "refuse_columnar",
        "refuse_columnar_reader",
        "refuse-columnar",
    )
    .await;

    let ack = columnar_ack(&mut ws, &columnar_insert("refuse_columnar", 1)).await;
    assert!(
        matches!(&ack.status, AckStatus::Rejected { reason } if *reason == permission_denied()),
        "a missing grant is a permission-denied reject, got {:?}",
        ack.status
    );
    assert_eq!(
        ack.reject_reason.as_deref(),
        Some(permission_denied().as_str())
    );
    assert_eq!(ack.applied_seq, 1, "the refusal consumes its sequence");
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 1);

    // The same open session answers the next sequence. A stalled stream
    // answers a gap at the refused sequence instead.
    let ack = columnar_ack(&mut ws, &columnar_insert("refuse_columnar", 2)).await;
    assert_ne!(ack.status, AckStatus::Gap { expected: 1 });
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 2);
}

/// A push to a collection the server does not hold is refused the same way on
/// every resend, so it consumes its sequence too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_columnar_push_to_a_missing_collection_is_rejected_and_its_stream_moves_on() {
    let h = Harness::start().await;
    let (mut ws, ack) = h
        .lite_session("refuse-missing", &["readwrite"], "refuse-missing", 1)
        .await;
    assert_ne!(ack.producer_id, 0);
    let not_found = ViolationType::CollectionNotFound {
        collection: "refuse_missing".into(),
    }
    .to_string();

    let ack = columnar_ack(&mut ws, &columnar_insert("refuse_missing", 1)).await;
    assert!(
        matches!(&ack.status, AckStatus::Rejected { reason } if *reason == not_found),
        "a missing collection is a collection-not-found reject, got {:?}",
        ack.status
    );
    assert_eq!(ack.applied_seq, 1, "the refusal consumes its sequence");
    assert_eq!(ack.accepted, 0);

    let ack = columnar_ack(&mut ws, &columnar_insert("refuse_missing", 2)).await;
    assert_ne!(ack.status, AckStatus::Gap { expected: 1 });
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 2);
}

fn kv_put(collection: &str, key: &str, seq: u64) -> KvPushMsg {
    KvPushMsg {
        lite_id: "refuse-kv".into(),
        collection: collection.into(),
        key: key.as_bytes().to_vec(),
        op: KvPushOp::Put {
            row: kv_row_msgpack(key, b"value").expect("encode row"),
            expire_at_ms: 0,
        },
        batch_id: seq,
        producer_id: 0,
        epoch: 0,
        seq,
    }
}

async fn kv_ack(ws: &mut Ws, msg: &KvPushMsg) -> KvPushAckMsg {
    send(ws, SyncMessageType::KvPush, msg).await;
    next_of(ws, SyncMessageType::KvPushAck)
        .await
        .unwrap_or_else(|| {
            panic!(
                "push seq {} got no ack: the session closed or stalled",
                msg.seq
            )
        })
        .decode_body()
        .expect("kv ack decodes")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_push_without_a_write_grant_is_rejected_and_its_stream_moves_on() {
    let h = Harness::start().await;
    h.exec(
        "CREATE COLLECTION refuse_kv (key STRING PRIMARY KEY, payload STRING) \
         WITH (engine='kv')",
    )
    .await;
    let mut ws = reader_session(&h, "refuse_kv", "refuse_kv_reader", "refuse-kv").await;

    let ack = kv_ack(&mut ws, &kv_put("refuse_kv", "k1", 1)).await;
    assert!(
        matches!(&ack.status, AckStatus::Rejected { reason } if *reason == permission_denied()),
        "a missing grant is a permission-denied reject, got {:?}",
        ack.status
    );
    assert_eq!(
        ack.reject_reason.as_deref(),
        Some(permission_denied().as_str())
    );
    assert_eq!(ack.applied_seq, 1, "the refusal consumes its sequence");
    assert!(!ack.accepted);

    let ack = kv_ack(&mut ws, &kv_put("refuse_kv", "k2", 2)).await;
    assert_ne!(ack.status, AckStatus::Gap { expected: 1 });
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 2);
}
