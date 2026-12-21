use super::*;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn make_session() -> SyncSession {
    SyncSession::new("test-session-1".into())
}

/// A frame whose body is a MessagePack string, which decodes as no
/// message struct.
fn garbage_frame(msg_type: SyncMessageType) -> SyncFrame {
    SyncFrame::try_encode(msg_type, &"not a message".to_string()).expect("encode")
}

#[tokio::test]
async fn undecodable_collection_schema_answers_a_failed_reject() {
    let mut session = make_session();
    let response = session
        .process_frame(
            &garbage_frame(SyncMessageType::CollectionSchema),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("process_frame")
        .expect("an undecodable announce is answered");

    assert_eq!(response.msg_type, SyncMessageType::CollectionSchemaReject);
    let reject: CollectionSchemaRejectMsg = response
        .try_decode_body()
        .expect("decode CollectionSchemaRejectMsg");
    assert_eq!(reject.name, "");
    assert_eq!(reject.refusal, CollectionSchemaRefusal::Failed);
    assert!(!reject.refusal.is_retryable());
}

#[tokio::test]
async fn undecodable_token_refresh_answers_a_failed_ack() {
    let mut session = make_session();
    let response = session
        .process_frame(
            &garbage_frame(SyncMessageType::TokenRefresh),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("process_frame")
        .expect("an undecodable token refresh is answered");

    assert_eq!(response.msg_type, SyncMessageType::TokenRefreshAck);
    let ack: TokenRefreshAckMsg = response
        .try_decode_body()
        .expect("decode TokenRefreshAckMsg");
    assert!(!ack.success);
}

#[tokio::test]
async fn undecodable_delta_push_draws_no_ack_and_counts_no_mutation() {
    let mut session = make_session();
    session.authenticated = true;
    let response = session
        .process_frame(
            &garbage_frame(SyncMessageType::DeltaPush),
            None,
            None,
            None,
            None,
        )
        .await
        .expect("process_frame");

    assert!(response.is_none());
    assert_eq!(session.mutations_processed, 0);
}

#[tokio::test]
async fn production_process_frame_denies_unauthorized_delta_before_provisional_ack() {
    // Retain the WAL and Data-Plane dispatcher endpoints for the complete
    // SharedState lifetime, matching the production-backed test fixture.
    let _tempdir = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&_tempdir.path().join("sync-session.wal"))
            .expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("construct shared state");

    let mut session = make_session();
    session.authenticated = true;
    session.tenant_id = Some(TenantId::new(1));
    session.username = Some("collection-reader".into());
    session.identity = Some(AuthenticatedIdentity::new_regular(
        7,
        "collection-reader",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::ApiKey,
        vec![Role::Custom("sync-reader".into())],
        None,
        AuthenticatedIdentity::default_database_set(false),
    ));

    let delta = nodedb_types::json_to_msgpack(&serde_json::json!({"status": "active"}))
        .expect("encode delta");
    let msg = DeltaPushMsg {
        collection: "orders".into(),
        document_id: "o1".into(),
        checksum: crc32c::crc32c(&delta),
        delta,
        peer_id: 1,
        mutation_id: 77,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let frame = SyncFrame::try_encode(SyncMessageType::DeltaPush, &msg).expect("encode frame");

    // This is the production process_frame path: shared state is supplied,
    // while audit/DLQ are deliberately not pre-locked by the caller.
    let response = session
        .process_frame(&frame, Some(&shared.rls), None, None, Some(&shared))
        .await
        .expect("process_frame")
        .expect("permission denial response");

    assert_eq!(response.msg_type, SyncMessageType::DeltaReject);
    assert_ne!(response.msg_type, SyncMessageType::DeltaAck);
    let reject: DeltaRejectMsg = response.decode_body().expect("decode rejection");
    assert_eq!(
        reject.compensation,
        Some(CompensationHint::PermissionDenied)
    );
    assert_eq!(session.mutations_processed, 0);
    assert_eq!(
        shared
            .audit
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .query_by_event(&AuditEvent::PermissionDenied)
            .len(),
        1,
        "the production authorization gate records exactly one denial"
    );
}
