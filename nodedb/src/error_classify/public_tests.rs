use nodedb_types::error::ErrorCode;

use super::*;
use crate::types::TenantId;

/// Control-Plane classification must be readable without consuming the
/// error — the native protocol renders a borrowed `&Error` and would
/// otherwise have nothing but `XX000` to send.
#[test]
fn borrowed_classification_matches_the_consuming_conversion() {
    let err = Error::CollectionNotFound {
        tenant_id: TenantId::new(0),
        collection: "users".to_owned(),
    };
    let borrowed = classify(&err);
    let owned: NodeDbError = err.into();

    assert_eq!(borrowed.code(), ErrorCode::COLLECTION_NOT_FOUND);
    assert_eq!(borrowed.code(), owned.code());
    assert_eq!(borrowed.message(), owned.message());
    assert!(borrowed.is_not_found());
}

/// A borrowed classification leaves the error intact for the caller to
/// keep rendering (the native path also formats its message from it).
#[test]
fn classification_does_not_consume_the_error() {
    let err = Error::RejectedAuthz {
        tenant_id: TenantId::new(7),
        resource: "secret_vault".to_owned(),
    };
    assert!(classify(&err).is_auth_denied());
    assert!(classify(&err).is_auth_denied());
    assert!(err.to_string().contains("secret_vault"));
}

/// Retry exhaustion carries the code of its cause: drift is a write
/// conflict, a refused gate is a rate refusal, and a pre-admission
/// failure keeps the class of the error that caused it.
#[test]
fn ollp_exhaustion_takes_the_code_of_its_cause() {
    let drift = Error::OllpExhausted {
        retries: 3,
        cause: crate::OllpExhaustedCause::PredicateDrift,
    };
    assert_eq!(classify(&drift).code(), ErrorCode::WRITE_CONFLICT);

    let refused = Error::OllpExhausted {
        retries: 3,
        cause: crate::OllpExhaustedCause::AdmissionRefused {
            detail: "circuit open".to_owned(),
        },
    };
    assert_eq!(classify(&refused).code(), ErrorCode::RATE_EXCEEDED);

    let pre_admission = Error::OllpExhausted {
        retries: 3,
        cause: crate::OllpExhaustedCause::PreAdmission(Box::new(Error::CollectionNotFound {
            tenant_id: TenantId::new(1),
            collection: "orders".to_owned(),
        })),
    };
    let public = classify(&pre_admission);
    assert_eq!(public.code(), ErrorCode::COLLECTION_NOT_FOUND);
    assert!(public.message().contains("orders"));
}

/// A retryable cluster refusal carries the code whose SQLSTATE class is
/// the one pgwire renders, so the class survives a node hop.
#[test]
fn retryable_cluster_refusals_carry_the_leader_class_code() {
    let quorum = Error::GroupQuorumUnavailable {
        group_id: 1,
        voters: vec![1, 2, 3],
        unreachable: vec![2, 3],
    };
    assert_eq!(classify(&quorum).code(), ErrorCode::NO_LEADER);
    let marks = Error::GroupMarksUnavailable {
        group_id: 1,
        refused_by: vec![2],
    };
    assert_eq!(classify(&marks).code(), ErrorCode::NO_LEADER);
    assert_eq!(
        classify(&Error::MetadataLeaderUnavailable).code(),
        ErrorCode::NO_LEADER
    );
    let superseded = Error::MetadataDdlSuperseded { log_index: 7 };
    assert_eq!(classify(&superseded).code(), ErrorCode::WRITE_CONFLICT);
    let behind = Error::AuthorizationStateBehind {
        detail: "roles".to_owned(),
    };
    assert_eq!(classify(&behind).code(), ErrorCode::STALE_READ_NOT_LEADER);
    let regression = Error::OffsetRegression {
        stream: "s".to_owned(),
        group: "g".to_owned(),
        partition_id: 0,
        offsets: Box::new(crate::error::RegressedOffsets {
            current: crate::event::cdc::CdcOffset {
                epoch: 1,
                index: 2,
                sequence: 2,
            },
            attempted: crate::event::cdc::CdcOffset {
                epoch: 1,
                index: 1,
                sequence: 1,
            },
        }),
    };
    assert_eq!(classify(&regression).code(), ErrorCode::DATA_EXCEPTION);
}

#[test]
fn session_and_per_user_connection_caps_classify_as_rate_exceeded() {
    assert_eq!(
        classify(&Error::SessionCapExceeded { cap: 8 }).code(),
        ErrorCode::RATE_EXCEEDED
    );
    assert_eq!(
        classify(&Error::UserConnectionCapExceeded { cap: 2 }).code(),
        ErrorCode::RATE_EXCEEDED
    );
}
