use super::super::super::super::wire::{DeltaRejectMsg, SyncMessageType};
use super::*;

fn delta(valid_from_ms: Option<i64>, valid_until_ms: Option<i64>) -> DeltaPushMsg {
    DeltaPushMsg {
        collection: "notes".into(),
        document_id: "n1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 9,
        checksum: 0,
        valid_from_ms,
        valid_until_ms,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 1,
        epoch: 1,
        seq: 1,
        device_id: 0,
        delta_signature: [0u8; 32],
        collection_incarnation: nodedb_types::Hlc::new(1_000, 0),
    }
}

fn rejected_field(outcome: DeltaDispatchOutcome) -> String {
    let frame = outcome.frame.expect("a refusal answers with a frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = frame.decode_body().expect("decode the reject");
    match reject.compensation {
        Some(CompensationHint::SchemaViolation { field, .. }) => field,
        other => panic!("expected a schema violation, got {other:?}"),
    }
}

#[test]
fn an_interval_lands_on_a_bitemporal_collection() {
    let change = admit_valid_time(&delta(Some(100), Some(200)), true)
        .unwrap_or_else(|_| panic!("a valid interval is admitted"));
    assert_eq!(change.from_ms, Some(100));
    assert_eq!(change.until_ms, Some(200));
}

#[test]
fn an_invalid_interval_is_a_typed_reject() {
    let Err(empty) = admit_valid_time(&delta(Some(200), Some(200)), true) else {
        panic!("an empty interval is refused");
    };
    assert_eq!(rejected_field(empty), TS_VALID_UNTIL);
    let Err(until_alone) = admit_valid_time(&delta(None, Some(200)), true) else {
        panic!("an end without a start is refused");
    };
    assert_eq!(rejected_field(until_alone), TS_VALID_UNTIL);
    let Err(plain) = admit_valid_time(&delta(Some(100), Some(200)), false) else {
        panic!("a collection without valid time refuses an interval");
    };
    assert_eq!(rejected_field(plain), TS_VALID_FROM);
}

fn interval_only(valid_from_ms: Option<i64>, valid_until_ms: Option<i64>) -> DeltaPushMsg {
    DeltaPushMsg {
        interval_only: true,
        ..delta(valid_from_ms, valid_until_ms)
    }
}

#[test]
fn an_interval_only_delta_lands_on_a_bitemporal_collection() {
    let change = admit_valid_time(&interval_only(Some(100), Some(300)), true)
        .unwrap_or_else(|_| panic!("an interval-only delta with bounds is admitted"));
    assert_eq!(change.from_ms, Some(100));
    assert_eq!(change.until_ms, Some(300));
}

#[test]
fn an_interval_only_delta_with_no_bound_is_a_typed_reject() {
    let Err(outcome) = admit_valid_time(&interval_only(None, None), true) else {
        panic!("an interval-only delta naming no bound is refused");
    };
    let frame = outcome.frame.expect("a refusal answers with a frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = frame.decode_body().expect("decode the reject");
    assert!(matches!(
        reject.compensation,
        Some(CompensationHint::Custom { ref constraint, .. })
            if constraint == CompensationHint::INTERVAL_ONLY
    ));
}

#[test]
fn an_interval_only_delta_on_a_plain_collection_is_a_typed_reject() {
    let Err(plain) = admit_valid_time(&interval_only(Some(100), Some(300)), false) else {
        panic!("a collection without valid time refuses an interval-only delta");
    };
    assert_eq!(rejected_field(plain), TS_VALID_FROM);
}
