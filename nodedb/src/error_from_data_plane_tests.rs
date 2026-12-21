use super::*;
use crate::bridge::envelope::CounterFault;

#[test]
fn constraint_code_classifies_as_constraint_violation() {
    let e = data_plane_code_to_public(ErrorCode::RejectedConstraint {
        constraint: "unique".into(),
        detail: "unique index 'idx_users_email' violation".into(),
    });
    assert!(e.is_constraint_violation());
    assert_eq!(e.code(), PublicCode::CONSTRAINT_VIOLATION);
}

#[test]
fn not_found_code_classifies_as_not_found() {
    assert!(data_plane_code_to_public(ErrorCode::NotFound).is_not_found());
}

#[test]
fn authz_and_rate_codes_keep_their_categories() {
    assert!(
        data_plane_code_to_public(ErrorCode::RejectedAuthz {
            resource: "RLS write policy on 'orders'".into(),
        })
        .is_auth_denied()
    );
    assert!(
        data_plane_code_to_public(ErrorCode::RateExceeded {
            gate: "login".into(),
            retry_after_ms: 500,
        })
        .is_rate_exceeded()
    );
}

#[test]
fn math_domain_codes_keep_their_public_code() {
    let log = data_plane_code_to_public(ErrorCode::InvalidArgumentForLogarithm {
        detail: "cannot take logarithm of zero".into(),
    });
    assert_eq!(log.code(), PublicCode::INVALID_ARGUMENT_FOR_LOGARITHM);
    let power = data_plane_code_to_public(ErrorCode::InvalidArgumentForPowerFunction {
        detail: "cannot take square root of a negative number".into(),
    });
    assert_eq!(
        power.code(),
        PublicCode::INVALID_ARGUMENT_FOR_POWER_FUNCTION
    );
    let text =
        data_plane_code_to_public(ErrorCode::InvalidTextRepresentation { detail: "x".into() });
    assert_eq!(text.code(), PublicCode::INVALID_TEXT_REPRESENTATION);
    let format = data_plane_code_to_public(ErrorCode::InvalidDatetimeFormat { detail: "x".into() });
    assert_eq!(format.code(), PublicCode::INVALID_DATETIME_FORMAT);
    let overflow =
        data_plane_code_to_public(ErrorCode::DatetimeFieldOverflow { detail: "x".into() });
    assert_eq!(overflow.code(), PublicCode::DATETIME_FIELD_OVERFLOW);
    let mismatch = data_plane_code_to_public(ErrorCode::DatatypeMismatch { detail: "x".into() });
    assert_eq!(mismatch.code(), PublicCode::DATATYPE_MISMATCH);
}

#[test]
fn counter_fault_carries_the_collection() {
    let e = data_plane_code_to_public(ErrorCode::CounterFault {
        collection: "counters".into(),
        fault: CounterFault::NotAnInteger,
    });
    assert_eq!(e.code(), PublicCode::INVALID_TEXT_REPRESENTATION);
    assert_eq!(
        e.message(),
        "value is not an integer or out of range on counters"
    );
    assert_eq!(
        e.details(),
        &nodedb_types::error::ErrorDetails::InvalidTextRepresentation {
            detail: "value is not an integer or out of range on counters".into()
        }
    );

    let e = data_plane_code_to_public(ErrorCode::CounterFault {
        collection: "counters".into(),
        fault: CounterFault::IntegerOverflow,
    });
    assert_eq!(e.code(), PublicCode::OVERFLOW);
    assert_eq!(
        e.message(),
        "increment or decrement would overflow on counters"
    );
    assert_eq!(
        e.details(),
        &nodedb_types::error::ErrorDetails::Overflow {
            collection: "counters".into()
        }
    );
}

#[test]
fn internal_stays_internal() {
    let e = data_plane_code_to_public(ErrorCode::Internal {
        detail: "io_uring submission failed".into(),
    });
    assert!(e.is_internal());
    assert_eq!(e.code(), PublicCode::INTERNAL);
}
