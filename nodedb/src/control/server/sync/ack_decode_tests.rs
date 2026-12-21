use super::*;

#[test]
fn a_rejected_wire_ack_preserves_its_consumed_frontier() {
    let bytes =
        zerompk::to_msgpack_vec(&SyncAckResult::rejected(ViolationType::PermissionDenied, 9))
            .unwrap();
    let ack = decode_core_ack(&bytes).expect("typed ACK");
    assert!(!ack.accepted);
    assert_eq!(ack.applied_seq, 9);
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
}

#[test]
fn strict_core_decoding_never_invents_a_frontier() {
    assert!(decode_core_ack(b"invalid msgpack").is_none());
    assert!(
        decode_core_error(&crate::Error::Internal {
            detail: "storage unavailable".into()
        })
        .is_none()
    );
    assert!(
        decode_core_error(&crate::Error::DataPlane(
            crate::bridge::envelope::ErrorCode::RejectedPrevalidation {
                reason: "ordinary validation error".into()
            }
        ))
        .is_none()
    );
}

#[test]
fn strict_core_errors_preserve_consumed_and_held_frontiers() {
    use crate::bridge::envelope::{ErrorCode, SyncHold};
    let error = crate::Error::DataPlane(ErrorCode::SyncRejected {
        violation: ViolationType::PermissionDenied,
        applied_seq: 7,
        provenance: nodedb_types::sync::wire::SyncProvenance {
            producer_id: 2,
            epoch: 1,
            stream_id: 3,
            seq: 7,
        },
    });
    let ack = decode_core_error(&error).unwrap();
    assert_eq!(ack.applied_seq, 7);
    assert!(!ack.accepted);
    assert!(matches!(ack.status, AckStatus::Rejected { .. }));
    let error = crate::Error::DataPlane(ErrorCode::SyncNotApplied {
        hold: SyncHold::Gap { expected: 5 },
        applied_seq: 4,
    });
    let ack = decode_core_error(&error).unwrap();
    assert_eq!(ack.applied_seq, 4);
    assert_eq!(ack.status, AckStatus::Gap { expected: 5 });
}
#[test]
fn only_a_consumed_refusal_carries_a_reject_reason() {
    for status in [AckStatus::Applied, AckStatus::Gap { expected: 2 }] {
        let payload =
            zerompk::to_msgpack_vec(&SyncAckResult::acked(status, 1)).expect("encode ACK");
        assert!(
            decode_core_ack(&payload)
                .expect("typed ACK")
                .reject_reason
                .is_none()
        );
    }
    let payload = zerompk::to_msgpack_vec(&SyncAckResult::rejected(
        ViolationType::ConstraintViolation {
            detail: "schema mismatch".into(),
        },
        2,
    ))
    .expect("encode refusal");
    let ack = decode_core_ack(&payload).expect("typed ACK");
    assert_eq!(
        ack.reject_reason.as_deref(),
        Some("constraint:schema mismatch")
    );
}
