use super::*;

#[test]
fn the_owner_hop_keeps_the_statement_trace() {
    let statement = TraceId::generate();
    assert_eq!(owner_hop_trace(statement), statement);
}

#[test]
fn a_statement_with_no_trace_gets_one_for_the_owner_hop() {
    assert_ne!(owner_hop_trace(TraceId::ZERO), TraceId::ZERO);
}

/// A write one group applied and a write a Calvin transaction aborted both
/// report drift. Any other error is final.
#[test]
fn both_forms_of_drift_ask_for_a_new_resolve() {
    assert!(is_resolution_drift(&crate::Error::DataPlane(
        ErrorCode::OllpRetryRequired
    )));
    assert!(is_resolution_drift(
        &crate::Error::CalvinSerializationConflict
    ));
    assert!(!is_resolution_drift(&crate::Error::Internal {
        detail: "x".into()
    }));
}
