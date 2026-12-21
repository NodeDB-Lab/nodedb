use super::*;
use crate::bridge::dispatch::OutcomeFloor;

/// Catch-up never steps past a record a live or held window owns, skips
/// one whose outcome is final, and sends a free one.
#[test]
fn catchup_waits_on_an_owned_record_and_skips_a_closed_one() {
    let floor = OutcomeFloor::new();
    floor.open_dispatched(Lsn::new(5)).hold();
    floor.open_dispatched(Lsn::new(6)).settle();

    assert!(matches!(plan_resend(&floor, Lsn::new(5)), Resend::Wait));
    assert!(matches!(plan_resend(&floor, Lsn::new(6)), Resend::Skip));
    match plan_resend(&floor, Lsn::new(7)) {
        Resend::Send(minted) => minted.settle(),
        Resend::Skip | Resend::Wait => panic!("a free record above the floor is sent"),
    }
}

/// A logged record a live install resolved under `Refuse` re-dispatches
/// under `ApplyByName`, so its install never refuses.
#[test]
fn a_redispatched_resolved_record_installs_by_name() {
    let batch = ResolvedTsBatch {
        measurement: "metrics".to_string(),
        columns: Vec::new(),
        timestamp_idx: 0,
        drift: TsDriftPolicy::Refuse,
        now_ms: 1_000,
        resolved_bytes: 0,
        emits_events: false,
        rows: Vec::new(),
        rejected: 0,
        first_rejection: None,
        carried_system: false,
    };
    let payload = batch.to_bytes().expect("encode batch");
    let redispatched =
        ResolvedTsBatch::from_bytes(&installs_by_name(payload)).expect("decode batch");
    assert_eq!(redispatched, batch.with_drift(TsDriftPolicy::ApplyByName));

    let garbage = vec![0xc1];
    assert_eq!(installs_by_name(garbage.clone()), garbage);
}
