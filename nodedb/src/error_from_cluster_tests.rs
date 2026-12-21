use nodedb_cluster::rpc_codec::TypedClusterError;
use nodedb_types::error::ErrorCode;

use super::Error;
use crate::types::TenantId;

/// A peer that never classified the failure sends `code == 0`. Decoding
/// yields the generic `Error::Internal` rather than fabricating a bogus
/// `ErrorCode(0)` classification.
#[test]
fn decode_zero_code_degrades_to_internal() {
    let wire = TypedClusterError::Internal {
        code: 0,
        message: "boom".to_owned(),
    };
    let err: Error = wire.into();
    match err {
        Error::Internal { detail } => assert_eq!(detail, "boom"),
        other => panic!("expected Error::Internal, got {other:?}"),
    }
}

/// A Calvin abort and a superseded collection cross a routed submit as the
/// same errors a local submit returns. A client retries both on 40001.
#[test]
fn calvin_aborts_and_schema_changes_survive_the_hop() {
    use crate::control::cluster::data_plane_error_wire::execution_error_to_typed;

    let rebuilt = Error::from(execution_error_to_typed(Error::CalvinSerializationConflict));
    assert!(
        matches!(rebuilt, Error::CalvinSerializationConflict),
        "got {rebuilt:?}"
    );
    let rebuilt = Error::from(execution_error_to_typed(Error::CalvinParticipantError));
    assert!(
        matches!(rebuilt, Error::CalvinParticipantError),
        "got {rebuilt:?}"
    );
    let rebuilt = Error::from(execution_error_to_typed(Error::RetryableSchemaChanged {
        descriptor: "recreated".to_owned(),
    }));
    match rebuilt {
        Error::RetryableSchemaChanged { descriptor } => assert_eq!(descriptor, "recreated"),
        other => panic!("expected Error::RetryableSchemaChanged, got {other:?}"),
    }
}

/// A remote peer that populated a real `ErrorCode` must decode to
/// `Error::RemoteTyped`, carrying that code forward instead of losing it.
#[test]
fn decode_real_code_becomes_remote_typed() {
    let wire = TypedClusterError::Internal {
        code: u32::from(ErrorCode::CONSTRAINT_VIOLATION.0),
        message: "duplicate key".to_owned(),
    };
    let err: Error = wire.into();
    match err {
        Error::RemoteTyped { code, message } => {
            assert_eq!(code, ErrorCode::CONSTRAINT_VIOLATION);
            assert_eq!(message, "duplicate key");
        }
        other => panic!("expected Error::RemoteTyped, got {other:?}"),
    }
}

/// Encoding a `RejectedConstraint` must keep its kind typed on the wire,
/// never flatten to `Internal`'s bare numeric code — a NOT NULL refusal
/// and a UNIQUE refusal both carry `CONSTRAINT_VIOLATION`, so a decoder
/// reading only the numeric code cannot tell them apart.
#[test]
fn encode_rejected_constraint_keeps_its_kind_typed() {
    let err = Error::RejectedConstraint {
        collection: "users".to_owned(),
        constraint: "not_null".to_owned(),
        detail: "column 'email' cannot be null".to_owned(),
    };
    let wire: TypedClusterError = err.into();
    match wire {
        TypedClusterError::RejectedConstraint {
            collection,
            constraint,
            detail,
        } => {
            assert_eq!(collection, "users");
            assert_eq!(constraint, "not_null");
            assert_eq!(detail, "column 'email' cannot be null");
        }
        other => panic!("expected TypedClusterError::RejectedConstraint, got {other:?}"),
    }
}

/// The wire round trip reconstructs `Error::RejectedConstraint` with its
/// kind intact, so the coordinator's SQLSTATE mapper sees the same
/// `constraint` field a local refusal would carry.
#[test]
fn rejected_constraint_round_trips_across_the_wire() {
    let original = Error::RejectedConstraint {
        collection: "orders".to_owned(),
        constraint: "not_null".to_owned(),
        detail: "column 'sku' cannot be null".to_owned(),
    };
    let wire: TypedClusterError = original.into();
    let decoded: Error = wire.into();
    match decoded {
        Error::RejectedConstraint {
            collection,
            constraint,
            detail,
        } => {
            assert_eq!(collection, "orders");
            assert_eq!(constraint, "not_null");
            assert_eq!(detail, "column 'sku' cannot be null");
        }
        other => panic!("expected Error::RejectedConstraint, got {other:?}"),
    }
}

/// Encoding then decoding a typed error must preserve the numeric code
/// end to end, which is the whole point of this fix.
#[test]
fn round_trip_preserves_code() {
    let original = Error::RejectedAuthz {
        tenant_id: TenantId::new(0),
        resource: "secret_vault".to_owned(),
    };
    let wire: TypedClusterError = original.into();
    let decoded: Error = wire.into();
    match decoded {
        Error::RemoteTyped { code, message } => {
            assert_eq!(code, ErrorCode::AUTHORIZATION_DENIED);
            assert!(message.contains("secret_vault"));
        }
        other => panic!("expected Error::RemoteTyped, got {other:?}"),
    }
}

/// A shard's Data-Plane verdict crosses the node hop verbatim: the code
/// itself survives, so the coordinator renders `22012`, not `XX000`.
#[test]
fn data_plane_verdict_round_trips_with_its_code() {
    let original = Error::DataPlane(crate::bridge::envelope::ErrorCode::DivisionByZero);
    let wire: TypedClusterError = original.into();
    assert!(matches!(wire, TypedClusterError::DataPlane { .. }));
    match Error::from(wire) {
        Error::DataPlane(code) => {
            assert_eq!(code, crate::bridge::envelope::ErrorCode::DivisionByZero);
        }
        other => panic!("expected Error::DataPlane, got {other:?}"),
    }
}
