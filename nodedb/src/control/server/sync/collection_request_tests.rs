use super::*;
use crate::types::TenantId;
use nodedb_types::Hlc;

#[test]
fn authenticated_session_without_tenant_is_refused() {
    let mut session = SyncSession::new("no-tenant".into());
    session.authenticated = true;
    assert_eq!(
        session.entry_refusal("docs").as_deref(),
        Some("session has no tenant")
    );

    let mut delta = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d1".into(),
        delta: vec![],
        peer_id: 1,
        mutation_id: 9,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: Hlc::ZERO,
        checksum: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let frame = session
        .refuse_delta_collection(&mut delta)
        .expect("missing tenant must yield DeltaReject");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = frame.decode_body().expect("decode DeltaReject");
    assert_eq!(reject.mutation_id, 9);
    assert_eq!(reject.reason, "session has no tenant");
    assert_eq!(session.mutations_rejected, 1);

    session.tenant_id = Some(TenantId::new(1));
    assert_eq!(session.entry_refusal("docs"), None);
    assert!(session.refuse_delta_collection(&mut delta).is_none());
}
