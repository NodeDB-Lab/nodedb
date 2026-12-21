use super::*;
use crate::bridge::envelope::ErrorCode;

#[test]
fn a_retryable_refusal_becomes_a_gap_at_the_senders_own_seq() {
    // Nothing applied, so the sender resumes at the seq it sent —
    // not one past it, which will skip the batch entirely.
    let error = crate::Error::DataPlane(ErrorCode::RetryableRefusal {
        reason: "shard is rebalancing".into(),
    });
    assert_eq!(
        ack_status_for_dispatch_error(&error, 9),
        AckStatus::Gap { expected: 9 }
    );
}

#[test]
fn a_refusal_typed_at_the_control_plane_is_retryable_too() {
    // The same refusal reaches this code already typed on some paths and
    // wrapped in DataPlane on others; both must classify identically.
    let error = crate::Error::RetryableRefusal {
        reason: "shard is rebalancing".into(),
    };
    assert_eq!(
        ack_status_for_dispatch_error(&error, 3),
        AckStatus::Gap { expected: 3 }
    );
}

#[test]
fn a_genuine_refusal_stays_terminal_and_carries_its_reason() {
    let error = crate::Error::DataPlane(ErrorCode::RejectedAuthz {
        resource: "RLS write policy on 'orders' rejected the row".into(),
    });
    match ack_status_for_dispatch_error(&error, 4) {
        AckStatus::Rejected { reason } => assert!(!reason.is_empty()),
        other => panic!("expected a terminal rejection, got {other:?}"),
    }
}

#[test]
fn a_timeout_is_retryable_because_it_refused_nothing() {
    // The reachable case: a dispatch that timed out never judged the write.
    // Reporting it terminal makes the sender drop a batch on every blip.
    let error = crate::Error::DeadlineExceeded {
        request_id: crate::types::RequestId::new(1),
    };
    assert_eq!(
        ack_status_for_dispatch_error(&error, 6),
        AckStatus::Gap { expected: 6 }
    );
}

#[test]
fn a_moved_leader_is_retryable() {
    let error = crate::Error::NotLeader {
        vshard_id: crate::types::VShardId::new(0),
        leader_node: 2,
        leader_addr: "10.0.0.2:9000".into(),
        leader_term: 3,
    };
    assert_eq!(
        ack_status_for_dispatch_error(&error, 2),
        AckStatus::Gap { expected: 2 }
    );
}

#[test]
fn shed_load_is_retryable_not_a_refusal_of_the_write() {
    let error = crate::Error::Backpressure {
        engine: nodedb_mem::EngineId::Timeseries,
    };
    assert_eq!(
        ack_status_for_dispatch_error(&error, 4),
        AckStatus::Gap { expected: 4 }
    );
}

#[test]
fn a_dispatch_refused_at_capacity_is_retryable_not_a_refusal_of_the_write() {
    let error = crate::Error::DispatchCapacity {
        scope: crate::DispatchCapacityScope::TenantInflight {
            tenant_id: crate::types::TenantId::new(1),
            inflight: 64,
            cap: 64,
        },
    };
    assert_eq!(
        ack_status_for_dispatch_error(&error, 4),
        AckStatus::Gap { expected: 4 }
    );
}

#[test]
fn an_unclassified_error_is_never_reported_as_applied() {
    // The failure mode this replaces: a dispatch error acked as `Applied`,
    // which retires a write that never landed.
    let error = crate::Error::Internal {
        detail: "bridge closed".into(),
    };
    assert_ne!(
        ack_status_for_dispatch_error(&error, 1),
        AckStatus::Applied,
        "a failed dispatch must never be reported as applied"
    );
}

/// A write aborted by a concurrent change, or not taken for want of a
/// quorum or under a rate gate, never got a verdict, so it is retried.
#[test]
fn retry_class_failures_are_retryable() {
    let errors = [
        crate::Error::CalvinSerializationConflict,
        crate::Error::GroupQuorumUnavailable {
            group_id: 1,
            voters: vec![1, 2, 3],
            unreachable: vec![2, 3],
        },
        crate::Error::RateExceeded {
            gate: "sync".into(),
            detail: "over budget".into(),
            retry_after_ms: 10,
        },
        crate::Error::DataPlane(ErrorCode::OllpRetryRequired),
        crate::Error::OllpExhausted {
            retries: 3,
            cause: crate::OllpExhaustedCause::PredicateDrift,
        },
        crate::Error::WalReadOnly {
            detail: "no space left on device".into(),
        },
    ];
    for error in errors {
        assert_eq!(
            ack_status_for_dispatch_error(&error, 5),
            AckStatus::Gap { expected: 5 },
            "{error:?}"
        );
    }
}

/// Retry exhaustion before admission takes the verdict of its cause.
#[test]
fn pre_admission_exhaustion_follows_its_cause() {
    let error = crate::Error::OllpExhausted {
        retries: 3,
        cause: crate::OllpExhaustedCause::PreAdmission(Box::new(crate::Error::BadRequest {
            detail: "bad key".into(),
        })),
    };
    assert!(matches!(
        ack_status_for_dispatch_error(&error, 5),
        AckStatus::Rejected { .. }
    ));
}
