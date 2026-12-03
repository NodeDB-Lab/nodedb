// SPDX-License-Identifier: BUSL-1.1

use std::sync::{Arc, Mutex};

use super::*;

type MockCallLog = Arc<Mutex<Vec<(TenantId, String, ColumnarDeleteWrite, SyncProvenance)>>>;

struct MockDispatcher {
    calls: MockCallLog,
    result: crate::Result<Vec<u8>>,
}

impl MockDispatcher {
    fn ok(applied_seq: u64) -> (Self, MockCallLog) {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let ack_result =
            nodedb_types::sync::wire::SyncAckResult::acked(AckStatus::Applied, applied_seq);
        let payload = zerompk::to_msgpack_vec(&ack_result).expect("encode SyncAckResult");
        (
            Self {
                calls: calls.clone(),
                result: Ok(payload),
            },
            calls,
        )
    }

    fn err() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            result: Err(crate::Error::Internal {
                detail: "mock failure".to_string(),
            }),
        }
    }
}

#[async_trait]
impl ColumnarDeleteDispatcher for MockDispatcher {
    async fn dispatch_delete(
        &self,
        tenant_id: TenantId,
        _vshard: VShardId,
        collection: String,
        write: ColumnarDeleteWrite,
        provenance: SyncProvenance,
    ) -> crate::Result<Vec<u8>> {
        self.calls
            .lock()
            .unwrap()
            .push((tenant_id, collection, write, provenance));
        match &self.result {
            Ok(b) => Ok(b.clone()),
            Err(crate::Error::DataPlane(code)) => Err(crate::Error::DataPlane(code.clone())),
            Err(crate::Error::RejectedAuthz {
                tenant_id,
                resource,
            }) => Err(crate::Error::RejectedAuthz {
                tenant_id: *tenant_id,
                resource: resource.clone(),
            }),
            Err(crate::Error::PolicyUnenforceable { detail }) => {
                Err(crate::Error::PolicyUnenforceable {
                    detail: detail.clone(),
                })
            }
            Err(e) => Err(crate::Error::Internal {
                detail: e.to_string(),
            }),
        }
    }
}

#[async_trait]
impl SyncRefusalDispatcher for MockDispatcher {
    async fn refuse(
        &self,
        _tenant_id: TenantId,
        _collection: &str,
        provenance: SyncProvenance,
        violation: ViolationType,
    ) -> crate::Result<Vec<u8>> {
        super::super::test_support::mock_refused(provenance, violation)
    }
}

fn make_session() -> SyncSession {
    SyncSession::new("test-columnar-delete-session".to_string())
}

fn encode_key(key: &Value) -> Vec<u8> {
    zerompk::to_msgpack_vec(key).expect("encode key")
}

fn keys_msg(collection: &str, keys: &[Value]) -> ColumnarDeleteMsg {
    ColumnarDeleteMsg {
        lite_id: "lite-test".to_string(),
        collection: collection.to_string(),
        op: ColumnarDeleteOp::Keys {
            pks: keys.iter().map(encode_key).collect(),
        },
        batch_id: 1,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    }
}

fn truncate_msg(collection: &str) -> ColumnarDeleteMsg {
    ColumnarDeleteMsg {
        lite_id: "lite-test".to_string(),
        collection: collection.to_string(),
        op: ColumnarDeleteOp::Truncate {
            erase_history: false,
        },
        batch_id: 2,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    }
}

fn decode_ack(frame: Option<SyncFrame>) -> ColumnarDeleteAckMsg {
    let frame = frame.expect("ack frame");
    assert_eq!(frame.msg_type, SyncMessageType::ColumnarDeleteAck);
    frame.decode_body().expect("ack body")
}

#[tokio::test]
async fn unauthenticated_returns_fence() {
    let mut session = make_session();
    let (mock, calls) = MockDispatcher::ok(0);
    let msg = keys_msg("metrics", &[Value::Integer(1), Value::Integer(2)]);

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 2);
    assert_eq!(ack.status, AckStatus::Fenced);

    let ack = decode_ack(
        session
            .handle_columnar_delete(&truncate_msg("metrics"), &mock)
            .await,
    );
    assert_eq!(ack.rejected, 1, "a truncate counts as one item");
    assert_eq!(ack.status, AckStatus::Fenced);
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn keys_frame_dispatches_and_acks() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mock, calls) = MockDispatcher::ok(4);
    let composite = Value::Array(vec![Value::String("eu".into()), Value::Integer(7)]);
    let mut msg = keys_msg("metrics", &[Value::Integer(1), composite.clone()]);
    msg.seq = 4;

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert_eq!(ack.accepted, 2);
    assert_eq!(ack.rejected, 0);
    assert_eq!(ack.applied_seq, 4);
    assert_eq!(ack.status, AckStatus::Applied);
    assert_eq!(session.mutations_processed, 2);

    let log = calls.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].1, "metrics");
    assert_eq!(
        log[0].2,
        ColumnarDeleteWrite::Keys(vec![Value::Integer(1), composite])
    );
    // Deletes ride the insert stream, so the two share one sequence order.
    assert_eq!(
        log[0].3.stream_id,
        stream_id_for(EngineKind::Columnar, "metrics")
    );
    assert_eq!(log[0].3.seq, 4);
}

#[tokio::test]
async fn truncate_frame_dispatches_and_acks() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mock, calls) = MockDispatcher::ok(1);

    let ack = decode_ack(
        session
            .handle_columnar_delete(&truncate_msg("metrics"), &mock)
            .await,
    );
    assert_eq!(ack.accepted, 1);
    assert_eq!(ack.rejected, 0);
    assert_eq!(ack.status, AckStatus::Applied);

    let log = calls.lock().unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(
        log[0].2,
        ColumnarDeleteWrite::Truncate {
            erase_history: false
        }
    );
}

#[tokio::test]
async fn an_erasing_truncate_carries_its_flag_to_the_dispatch() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mock, calls) = MockDispatcher::ok(1);
    let mut msg = truncate_msg("metrics");
    msg.op = ColumnarDeleteOp::Truncate {
        erase_history: true,
    };

    session.handle_columnar_delete(&msg, &mock).await;

    let log = calls.lock().unwrap();
    assert_eq!(
        log[0].2,
        ColumnarDeleteWrite::Truncate {
            erase_history: true
        }
    );
}

#[tokio::test]
async fn empty_keys_frame_still_dispatches_for_its_sequence() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mock, calls) = MockDispatcher::ok(3);
    let mut msg = keys_msg("metrics", &[]);
    msg.seq = 3;

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 0);
    assert_eq!(ack.applied_seq, 3);
    assert_eq!(ack.status, AckStatus::Applied);
    let log = calls.lock().unwrap();
    assert_eq!(log.len(), 1, "the frame's sequence must reach the gate");
    assert_eq!(log[0].2, ColumnarDeleteWrite::Keys(Vec::new()));
}

#[tokio::test]
async fn unknown_dispatch_outcome_closes_without_ack() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let mock = MockDispatcher::err();
    let msg = keys_msg("metrics", &[Value::Integer(1)]);

    assert!(session.handle_columnar_delete(&msg, &mock).await.is_none());
}

#[tokio::test]
async fn malformed_keys_and_payloads_close_without_ack() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mut mock, calls) = MockDispatcher::ok(1);
    let mut msg = keys_msg("metrics", &[Value::Integer(1)]);
    if let ColumnarDeleteOp::Keys { pks } = &mut msg.op {
        pks[0] = vec![0xc1];
    }
    assert!(session.handle_columnar_delete(&msg, &mock).await.is_none());
    assert!(calls.lock().expect("calls").is_empty());

    let msg = keys_msg("metrics", &[Value::Integer(1)]);
    mock.result = Ok(Vec::new());
    assert!(session.handle_columnar_delete(&msg, &mock).await.is_none());
}

#[tokio::test]
async fn typed_refusal_and_hold_preserve_actual_frontiers() {
    use crate::bridge::envelope::{ErrorCode, SyncHold};
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mut mock, _) = MockDispatcher::ok(1);
    let mut msg = keys_msg("metrics", &[Value::Integer(1)]);
    msg.seq = 5;
    mock.result = Err(crate::Error::DataPlane(ErrorCode::SyncRejected {
        violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
        applied_seq: 19,
        provenance: SyncProvenance {
            producer_id: 1,
            epoch: 1,
            stream_id: 2,
            seq: 5,
        },
    }));
    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 19);
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 1);

    mock.result = Err(crate::Error::DataPlane(ErrorCode::SyncNotApplied {
        hold: SyncHold::Gap { expected: 3 },
        applied_seq: 2,
    }));
    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert_eq!(ack.status, AckStatus::Gap { expected: 3 });
    assert_eq!(ack.applied_seq, 2);
    assert_eq!(ack.accepted, 0);
}

/// An erasing truncate from a writer without `Admin` is refused for good: its
/// sequence is consumed, and the ack rejects it at that sequence.
#[tokio::test]
async fn a_refused_erasing_truncate_rejects_at_the_frame_sequence() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mut mock, _) = MockDispatcher::ok(1);
    mock.result = Err(crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(0),
        resource: "collection 'metrics' requires Admin".into(),
    });
    let mut msg = truncate_msg("metrics");
    msg.op = ColumnarDeleteOp::Truncate {
        erase_history: true,
    };
    msg.seq = 6;

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);

    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 6);
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 1);
}

/// A truncate under a write policy is refused the same way on every resend,
/// so it consumes its sequence instead of closing the session.
#[tokio::test]
async fn a_truncate_under_a_write_policy_rejects_at_the_frame_sequence() {
    let mut session = make_session();
    session.authenticated = true;
    session
        .tenant_id
        .get_or_insert(crate::types::TenantId::new(1));
    let (mut mock, _) = MockDispatcher::ok(1);
    mock.result = Err(crate::Error::PolicyUnenforceable {
        detail: "RLS write policy on 'metrics' cannot be enforced for this operation".into(),
    });
    let mut msg = truncate_msg("metrics");
    msg.seq = 9;

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);

    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    assert_eq!(ack.applied_seq, 9);
    assert_eq!(ack.reject_reason.as_deref(), Some("permission_denied"));
}

#[tokio::test]
async fn authenticated_without_tenant_is_fenced_without_dispatch() {
    let mut session = make_session();
    session.authenticated = true;
    session.tenant_id = None;
    let (mock, calls) = MockDispatcher::ok(0);
    let msg = keys_msg("metrics", &[Value::Integer(1)]);

    let ack = decode_ack(session.handle_columnar_delete(&msg, &mock).await);
    assert_eq!(ack.status, AckStatus::Fenced);
    assert_eq!(ack.accepted, 0);
    assert_eq!(ack.rejected, 1);
    assert!(calls.lock().unwrap().is_empty());
}
