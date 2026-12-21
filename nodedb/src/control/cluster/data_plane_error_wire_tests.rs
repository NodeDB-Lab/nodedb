use super::*;
use crate::bridge::envelope::{CounterFault, SyncHold};
use nodedb_cluster::rpc_codec::TypedClusterError;
use nodedb_types::text_search::TextColumnFault;

#[test]
fn text_column_code_roundtrips_verbatim() {
    for fault in [
        TextColumnFault::Undeclared,
        TextColumnFault::NotText {
            data_type: "INT".into(),
        },
        TextColumnFault::NotAColumn,
        TextColumnFault::NotIndexed,
        TextColumnFault::IndexBuilding,
    ] {
        let original = ErrorCode::TextColumn {
            collection: "docs".into(),
            column: "title".into(),
            fault,
        };
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
}

#[test]
fn a_core_fail_stop_roundtrips_verbatim() {
    let original = ErrorCode::CoreFailStopped {
        core_id: 3,
        detail: "rollback failed".into(),
    };
    let wire = DataPlaneErrorCode::from(original.clone());
    assert_eq!(ErrorCode::from(wire), original);
}

#[test]
fn division_by_zero_survives_the_wire_hop() {
    let wire = DataPlaneErrorCode::from(ErrorCode::DivisionByZero);
    assert_eq!(ErrorCode::from(wire), ErrorCode::DivisionByZero);
}

#[test]
fn object_state_codes_roundtrip_verbatim() {
    for original in [
        ErrorCode::UndefinedObject {
            object: "document \"doc\" in collection \"notes\"".into(),
        },
        ErrorCode::ObjectNotInPrerequisiteState {
            object: "CRDT version".into(),
            detail: "version predates the compaction boundary".into(),
        },
    ] {
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
}

#[test]
fn payload_bearing_code_roundtrips_verbatim() {
    let original = ErrorCode::RejectedConstraint {
        constraint: "unique".into(),
        detail: "key (id)=(7) already exists".into(),
    };
    let wire = DataPlaneErrorCode::from(original.clone());
    assert_eq!(ErrorCode::from(wire), original);
}

/// A value refusal crosses the hop as its own verdict, from a Data-Plane
/// code and from a Control-Plane error alike.
#[test]
fn value_refusals_cross_the_hop_verbatim() {
    let detail = "column 'n': cannot parse 'x' as INT".to_string();
    for original in [
        ErrorCode::InvalidTextRepresentation {
            detail: detail.clone(),
        },
        ErrorCode::DatatypeMismatch {
            detail: detail.clone(),
        },
        ErrorCode::InvalidDatetimeFormat {
            detail: detail.clone(),
        },
        ErrorCode::DatetimeFieldOverflow {
            detail: detail.clone(),
        },
        ErrorCode::CardinalityViolation {
            detail: detail.clone(),
        },
        ErrorCode::InvalidArgumentForLogarithm {
            detail: detail.clone(),
        },
        ErrorCode::InvalidArgumentForPowerFunction {
            detail: detail.clone(),
        },
    ] {
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
    match execution_error_to_typed(crate::Error::InvalidTextRepresentation {
        detail: detail.clone(),
    }) {
        TypedClusterError::DataPlane { code } => assert_eq!(
            code,
            DataPlaneErrorCode::InvalidTextRepresentation {
                detail: detail.clone()
            }
        ),
        other => panic!("expected DataPlane, got {other:?}"),
    }
    match execution_error_to_typed(crate::Error::DatatypeMismatch {
        detail: detail.clone(),
    }) {
        TypedClusterError::DataPlane { code } => {
            assert_eq!(code, DataPlaneErrorCode::DatatypeMismatch { detail })
        }
        other => panic!("expected DataPlane, got {other:?}"),
    }
}

#[test]
fn execution_error_keeps_a_data_plane_verdict_typed() {
    let typed = execution_error_to_typed(crate::Error::DataPlane(ErrorCode::DivisionByZero));
    match typed {
        TypedClusterError::DataPlane { code } => {
            assert_eq!(code, DataPlaneErrorCode::DivisionByZero);
        }
        other => panic!("expected DataPlane, got {other:?}"),
    }
}

/// A non-verdict failure stays `Internal`, but with its real numeric
/// class rather than a plan-decode code.
#[test]
fn execution_error_classifies_a_non_verdict_failure() {
    let typed = execution_error_to_typed(crate::Error::PlanError {
        detail: "unresolved exchange".to_owned(),
    });
    match typed {
        TypedClusterError::Internal { code, message } => {
            assert_ne!(code, nodedb_cluster::rpc_codec::PLAN_DECODE_FAILED);
            assert!(message.contains("unresolved exchange"));
        }
        other => panic!("expected Internal, got {other:?}"),
    }
}

#[test]
fn dispatch_capacity_code_roundtrips_verbatim() {
    let original = ErrorCode::DispatchCapacity {
        reason: "tenant 1 holds 64/64 in-flight requests".into(),
    };
    let wire = DataPlaneErrorCode::from(original.clone());
    assert_eq!(
        wire,
        DataPlaneErrorCode::DispatchCapacity {
            reason: "tenant 1 holds 64/64 in-flight requests".into(),
        }
    );
    assert_eq!(ErrorCode::from(wire), original);
}

#[test]
fn sync_not_applied_roundtrips_verbatim() {
    for hold in [
        SyncHold::Duplicate,
        SyncHold::Fenced,
        SyncHold::Gap { expected: 7 },
    ] {
        let original = ErrorCode::SyncNotApplied {
            hold,
            applied_seq: 6,
        };
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
}

#[test]
fn expired_before_execution_roundtrips_verbatim() {
    let wire = DataPlaneErrorCode::from(ErrorCode::ExpiredBeforeExecution);
    assert_eq!(wire, DataPlaneErrorCode::ExpiredBeforeExecution);
    assert_eq!(ErrorCode::from(wire), ErrorCode::ExpiredBeforeExecution);
}

#[test]
fn counter_fault_roundtrips_verbatim() {
    for fault in [
        CounterFault::NotAnInteger,
        CounterFault::NotAFloat,
        CounterFault::IntegerOverflow,
        CounterFault::NonFinite,
    ] {
        let original = ErrorCode::CounterFault {
            collection: "counters".into(),
            fault,
        };
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
}

#[test]
fn counted_code_roundtrips_across_the_u64_wire_field() {
    let original = ErrorCode::RecursionDepthExceeded {
        cte_name: "parts".into(),
        max_depth: 128,
    };
    let wire = DataPlaneErrorCode::from(original.clone());
    assert_eq!(ErrorCode::from(wire), original);
}

/// A failed rollback crosses the hop with the typed cause of its
/// reverse write, nested codes included.
#[test]
fn rollback_failed_keeps_its_typed_cause_across_the_hop() {
    for cause in [
        None,
        Some(Box::new(ErrorCode::Internal {
            detail: "storage error (sparse): commit".into(),
        })),
        Some(Box::new(ErrorCode::RollbackFailed {
            entry_index: 1,
            detail: "inner".into(),
            cause: Some(Box::new(ErrorCode::DivisionByZero)),
        })),
    ] {
        let original = ErrorCode::RollbackFailed {
            entry_index: 4,
            detail: "restoring row r1".into(),
            cause,
        };
        let wire = DataPlaneErrorCode::from(original.clone());
        assert_eq!(ErrorCode::from(wire), original);
    }
}
