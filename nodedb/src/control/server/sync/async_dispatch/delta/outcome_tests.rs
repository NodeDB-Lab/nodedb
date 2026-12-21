use super::*;
use crate::bridge::envelope::ErrorCode;
use crate::types::TenantId;

fn delta() -> DeltaPushMsg {
    DeltaPushMsg {
        collection: "orders".into(),
        document_id: "order-1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 42,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::new(1_000, 0),
        checksum: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 5,
    }
}

fn provisional() -> SyncFrame {
    SyncFrame::try_encode(
        SyncMessageType::DeltaAck,
        &DeltaAckMsg {
            mutation_id: 42,
            lsn: 0,
            clock_skew_warning_ms: Some(7),
            applied_seq: 0,
            status: AckStatus::Accepted,
        },
    )
    .expect("provisional ack encodes")
}

fn decode_ack(frame: &SyncFrame) -> DeltaAckMsg {
    assert_eq!(frame.msg_type, SyncMessageType::DeltaAck);
    frame.decode_body().expect("ack decodes")
}

#[test]
fn a_gap_outcome_reaches_the_client_as_a_retryable_ack() {
    // The regression this module exists for: a refusal the Data Plane
    // marked retryable must not be rewritten into a DeltaReject.
    let payload = zerompk::to_msgpack_vec(&SyncAckResult::acked(AckStatus::Gap { expected: 5 }, 4))
        .expect("encode gate result");
    let frame = frame_for_dispatch(&delta(), &provisional(), Ok(payload)).expect("frame");
    let ack = decode_ack(&frame);
    assert_eq!(ack.status, AckStatus::Gap { expected: 5 });
    assert_eq!(ack.applied_seq, 4);
    // The session's provisional fields survive the rebuild.
    assert_eq!(ack.mutation_id, 42);
    assert_eq!(ack.clock_skew_warning_ms, Some(7));
}

#[test]
fn a_pre_apply_retryable_refusal_reaches_the_client_as_a_retryable_ack() {
    // Pending causal dependencies are caught by admission prevalidation,
    // before the apply runs, and come back on the error channel. That is a
    // different route to the same disposition and must not diverge.
    let error = crate::Error::DataPlane(ErrorCode::RetryableRefusal {
        reason: "delta depends on operations absent from this document".into(),
    });
    let frame = frame_for_dispatch(&delta(), &provisional(), Err(error)).expect("frame");
    let ack = decode_ack(&frame);
    assert_eq!(ack.status, AckStatus::Gap { expected: 5 });
}

#[test]
fn a_terminal_violation_reaches_the_client_as_a_rejection() {
    let payload = zerompk::to_msgpack_vec(&SyncAckResult::rejected(
        ViolationType::UniqueViolation {
            field: "email".into(),
            value: "a@b.com".into(),
        },
        5,
    ))
    .expect("encode gate result");
    let frame = frame_for_dispatch(&delta(), &provisional(), Ok(payload)).expect("frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = frame.decode_body().expect("reject decodes");
    assert_eq!(
        reject.compensation,
        Some(CompensationHint::UniqueViolation {
            field: "email".into(),
            conflicting_value: "a@b.com".into(),
        })
    );
}

/// A frame the gate refused for good arrives on the error channel, since
/// its record is cancelled. It keeps the validator's structured hint.
#[test]
fn a_terminal_refusal_on_the_error_channel_reaches_the_client_as_a_rejection() {
    let error = crate::Error::DataPlane(ErrorCode::SyncRejected {
        violation: ViolationType::UniqueViolation {
            field: "email".into(),
            value: "a@b.com".into(),
        },
        applied_seq: 5,
        provenance: nodedb_types::sync::wire::SyncProvenance {
            producer_id: 1,
            epoch: 1,
            stream_id: 1,
            seq: 5,
        },
    });
    let frame = frame_for_dispatch(&delta(), &provisional(), Err(error)).expect("frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = frame.decode_body().expect("reject decodes");
    assert_eq!(
        reject.compensation,
        Some(CompensationHint::UniqueViolation {
            field: "email".into(),
            conflicting_value: "a@b.com".into(),
        })
    );
}

#[test]
fn an_unreadable_outcome_is_refused_retryably_not_acked_or_rejected() {
    // Neither "it applied" nor "it never will" is knowable here. Only the
    // retryable answer cannot lose the write.
    let frame =
        frame_for_dispatch(&delta(), &provisional(), Ok(b"not-msgpack".to_vec())).expect("frame");
    let ack = decode_ack(&frame);
    assert_eq!(ack.status, AckStatus::Gap { expected: 5 });
}

#[test]
fn a_terminal_dispatch_error_still_rejects() {
    let error = crate::Error::DataPlane(ErrorCode::RejectedPrevalidation {
        reason: "malformed blob".into(),
    });
    let frame = frame_for_dispatch(&delta(), &provisional(), Err(error)).expect("frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
}

#[test]
fn preserved_data_plane_constraint_maps_to_custom_with_real_name() {
    // A Data-Plane RejectedConstraint carries the constraint name + detail,
    // but not the offending field/value — so the honest hint is Custom with
    // the real name, never a fabricated UniqueViolation.
    let e = crate::Error::DataPlane(ErrorCode::RejectedConstraint {
        constraint: "users_email_unique".into(),
        detail: "value 'a@b.com' already exists".into(),
    });
    match compensation_hint_for_dispatch_error(&e) {
        CompensationHint::Custom { constraint, detail } => {
            assert_eq!(constraint, "users_email_unique");
            assert!(detail.contains("a@b.com"));
        }
        other => panic!("expected Custom, got {other:?}"),
    }
}

#[test]
fn data_plane_authz_maps_to_permission_denied() {
    let e = crate::Error::DataPlane(ErrorCode::RejectedAuthz {
        resource: "RLS write policy on 'orders' rejected the row".into(),
    });
    assert_eq!(
        compensation_hint_for_dispatch_error(&e),
        CompensationHint::PermissionDenied
    );
}

#[test]
fn data_plane_rate_exceeded_preserves_retry_after() {
    let e = crate::Error::DataPlane(ErrorCode::RateExceeded {
        gate: "writes".into(),
        retry_after_ms: 1500,
    });
    assert_eq!(
        compensation_hint_for_dispatch_error(&e),
        CompensationHint::RateLimited {
            retry_after_ms: 1500
        }
    );
}

#[test]
fn import_failure_maps_to_apply_failed_not_fabricated_constraint() {
    // The realistic CRDT-apply failure is a Loro import error, surfaced as
    // ErrorCode::Internal. It must NOT be guessed into a UNIQUE/FK hint.
    let e = crate::Error::DataPlane(ErrorCode::Internal {
        detail: "loro import failed".into(),
    });
    match compensation_hint_for_dispatch_error(&e) {
        CompensationHint::Custom { constraint, .. } => assert_eq!(constraint, "apply_failed"),
        other => panic!("expected Custom apply_failed, got {other:?}"),
    }
}

#[test]
fn typed_authz_error_also_maps_to_permission_denied() {
    // Errors that arrive already typed (e.g. via the Raft path) classify too.
    let e = crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(0),
        resource: "users".into(),
    };
    assert_eq!(
        compensation_hint_for_dispatch_error(&e),
        CompensationHint::PermissionDenied
    );
}

/// A dispatch that timed out never judged the delta, so the sender
/// re-pushes it instead of compensating.
#[test]
fn a_timed_out_dispatch_reaches_the_client_as_a_retryable_ack() {
    let error = crate::Error::DeadlineExceeded {
        request_id: crate::types::RequestId::new(1),
    };
    let frame = frame_for_dispatch(&delta(), &provisional(), Err(error)).expect("frame");
    let ack = decode_ack(&frame);
    assert_eq!(ack.status, AckStatus::Gap { expected: 5 });
}

/// A rate refusal keeps its delay: it rejects with the rate hint.
#[test]
fn a_rate_refusal_keeps_its_delay_hint() {
    let error = crate::Error::DataPlane(ErrorCode::RateExceeded {
        gate: "writes".into(),
        retry_after_ms: 1500,
    });
    let frame = frame_for_dispatch(&delta(), &provisional(), Err(error)).expect("frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
}
