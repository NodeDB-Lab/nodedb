use super::super::test_fixtures::{authz, deadline, internal, not_found, not_leader};
use super::*;

#[test]
fn resp_not_leader() {
    let msg = GatewayErrorMap::to_resp(&not_leader());
    assert!(msg.starts_with("MOVED"));
}

#[test]
fn resp_deadline() {
    let msg = GatewayErrorMap::to_resp(&deadline());
    assert!(msg.starts_with("TIMEOUT"));
}

#[test]
fn resp_not_found() {
    let msg = GatewayErrorMap::to_resp(&not_found());
    assert!(msg.starts_with("NOTFOUND"));
}

#[test]
fn resp_authz() {
    let msg = GatewayErrorMap::to_resp(&authz());
    assert!(msg.starts_with("NOPERM"));
}

#[test]
fn resp_internal() {
    let msg = GatewayErrorMap::to_resp(&internal());
    assert!(msg.starts_with("ERR"));
}

#[test]
fn resp_type_mismatch_is_wrongtype() {
    let err = Error::TypeMismatch {
        collection: "c".into(),
        key: "k".into(),
        detail: "key holds a bare value, not a hash".into(),
    };
    let msg = GatewayErrorMap::to_resp(&err);
    assert!(msg.starts_with("WRONGTYPE "), "{msg}");
}

#[test]
fn resp_counter_faults_use_the_redis_error_text() {
    use crate::bridge::envelope::{CounterFault, ErrorCode};
    let cases = [
        (
            CounterFault::NotAnInteger,
            "ERR value is not an integer or out of range",
        ),
        (CounterFault::NotAFloat, "ERR value is not a valid float"),
        (
            CounterFault::IntegerOverflow,
            "ERR increment or decrement would overflow",
        ),
        (
            CounterFault::NonFinite,
            "ERR increment would produce NaN or Infinity",
        ),
    ];
    for (fault, expected) in cases {
        let err = Error::DataPlane(ErrorCode::CounterFault {
            collection: "counters".into(),
            fault,
        });
        assert_eq!(GatewayErrorMap::to_resp(&err), expected);
    }
}

#[test]
fn to_resp_remote_typed_is_wired_to_helper() {
    use nodedb_types::error::ErrorCode;
    let err = Error::RemoteTyped {
        code: ErrorCode::CONSTRAINT_VIOLATION,
        message: "unique key clash".into(),
    };
    let msg = GatewayErrorMap::to_resp(&err);
    assert_eq!(msg, "CONSTRAINT unique key clash");
}

/// A variant with no arm of its own takes the prefix of its public code.
#[test]
fn resp_prefix_follows_the_public_code() {
    let err = Error::CrdtAdmissionTimeout {
        vshard_id: crate::types::VShardId::new(1),
        timeout_ms: 10,
    };
    assert!(GatewayErrorMap::to_resp(&err).starts_with("TIMEOUT "));
}
