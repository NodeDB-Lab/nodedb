use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

fn applied(payload: &[u8]) -> AppliedWrite {
    AppliedWrite::new(payload.to_vec())
}

#[test]
fn a_second_copy_of_a_proposal_finds_the_first_copys_outcome() {
    let mut ledger = ProposalLedger::new(8);
    assert!(ledger.prior(77).is_none());
    ledger.note(77, Some(Ok(applied(b"first"))));
    match ledger.prior(77) {
        Some(PriorApply::Outcome(Ok(result))) => assert_eq!(result.payload, b"first"),
        other => panic!("expected the first copy's result, got {other:?}"),
    }
    assert!(ledger.prior(78).is_none());
}

#[test]
fn the_no_key_sentinel_never_deduplicates() {
    let mut ledger = ProposalLedger::new(8);
    ledger.note(0, None);
    assert!(ledger.prior(0).is_none());
}

#[test]
fn the_oldest_key_is_evicted_past_capacity() {
    let mut ledger = ProposalLedger::new(2);
    ledger.note(10, None);
    ledger.note(11, None);
    ledger.note(12, None);
    assert!(ledger.prior(10).is_none());
    assert!(ledger.prior(11).is_some());
    assert!(ledger.prior(12).is_some());
}

#[test]
fn a_key_noted_twice_holds_one_eviction_slot() {
    let mut ledger = ProposalLedger::new(2);
    ledger.note(10, None);
    ledger.note(10, None);
    ledger.note(11, None);
    assert!(ledger.prior(10).is_some());
    assert!(ledger.prior(11).is_some());
}

fn open_wal(dir: &tempfile::TempDir) -> crate::wal::WalManager {
    crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open wal")
}

#[test]
fn a_redelivered_key_is_skipped_after_the_ledger_rebuilds_from_keyed_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let (tid, vs, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    wal.appender(0xAB)
        .with_event_source(crate::event::EventSource::User)
        .append_put(tid, vs, db, b"keyed")
        .expect("append keyed put");
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(tid, vs, db, b"unkeyed")
        .expect("append unkeyed put");
    wal.sync().expect("sync wal");

    let ledger =
        ProposalLedger::from_records(&wal.replay().expect("replay wal"), PROPOSAL_LEDGER_CAPACITY);
    assert!(matches!(ledger.prior(0xAB), Some(PriorApply::NoOutcome)));
    assert!(ledger.prior(0xCD).is_none());
}

#[test]
fn a_cancelled_forward_record_leaves_its_proposal_replayable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let (tid, vs, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let forward = wal
        .appender(0xAB)
        .with_event_source(crate::event::EventSource::User)
        .append_put(tid, vs, db, b"refused")
        .expect("append keyed put");
    wal.appender(NO_APPLY_KEY)
        .append_write_aborted(tid, vs, db, forward)
        .expect("append unkeyed abort");
    let final_forward = wal
        .appender(0xCD)
        .with_event_source(crate::event::EventSource::User)
        .append_put(tid, vs, db, b"refused for good")
        .expect("append keyed put");
    wal.appender(0xCD)
        .append_write_aborted(tid, vs, db, final_forward)
        .expect("append keyed abort");
    wal.sync().expect("sync wal");

    let ledger =
        ProposalLedger::from_records(&wal.replay().expect("replay wal"), PROPOSAL_LEDGER_CAPACITY);
    assert!(
        ledger.prior(0xAB).is_none(),
        "a non-final refusal stays replayable"
    );
    assert!(
        ledger.prior(0xCD).is_some(),
        "a final refusal is the proposal's outcome"
    );
}

#[test]
fn a_proposal_applied_marker_is_appended_only_under_an_apply_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(&dir);
    let (tid, vs, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    assert!(
        wal.appender(NO_APPLY_KEY)
            .append_proposal_applied(tid, vs, db)
            .expect("append with no apply key")
            .is_none()
    );
    assert!(
        wal.appender(0xEF)
            .append_proposal_applied(tid, vs, db)
            .expect("append under an apply key")
            .is_some()
    );
    wal.sync().expect("sync wal");

    let ledger =
        ProposalLedger::from_records(&wal.replay().expect("replay wal"), PROPOSAL_LEDGER_CAPACITY);
    assert!(ledger.prior(0xEF).is_some());
}
