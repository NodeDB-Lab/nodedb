use super::*;

fn empty() -> CalvinAppliedLedger {
    CalvinAppliedLedger::new(NOT_YET_APPLIED_EPOCH, BTreeSet::new())
}

/// A mirror's position and this cluster's position with the same numbers
/// sit in separate ledgers, and a snapshot of all names each one.
#[test]
fn a_mirror_ledger_never_answers_for_the_local_one() {
    let ledgers = CalvinAppliedLedgers::default();
    ledgers.get_or_create(3).mark_applied(4, 1);
    let mirror = ledgers.get_or_create_mirror(1024, 3);
    assert!(!mirror.is_applied(4, 1));
    assert!(mirror.claim(4, 1).is_ok());
    mirror.mark_applied(4, 1);
    assert_eq!(ledgers.mirrors_on(3), vec![1024]);

    let mut saved = ledgers.snapshot_all();
    saved.sort_by_key(|state| state.mirror_database);
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].mirror_database, None);
    assert_eq!(saved[1].mirror_database, Some(1024));

    ledgers.remove(3);
    assert!(ledgers.get_mirror(1024, 3).is_none());
    assert!(ledgers.get(3).is_none());
}

#[test]
fn a_ledger_answers_like_the_gate() {
    let ledger = empty();
    assert!(!ledger.is_applied(0, 0));
    ledger.mark_applied(3, 1);
    assert!(ledger.is_applied(3, 1));
    assert!(!ledger.is_applied(3, 0));
    ledger.fold(3);
    assert!(ledger.is_applied(3, 0));
    assert!(ledger.is_applied(2, 9));
    assert!(!ledger.is_applied(4, 0));
    // A mark at or below the watermark changes nothing.
    ledger.mark_terminal(1, 0);
    assert!(ledger.is_applied(1, 0));
    // A lower watermark never moves it back.
    ledger.fold(1);
    assert!(ledger.is_applied(3, 0));
    assert_eq!(ledger.max_applied_epoch(), 3);
}

#[test]
fn a_claim_refuses_a_claimed_or_applied_position() {
    let ledger = empty();
    assert_eq!(ledger.claim(2, 0), Ok(()));
    assert_eq!(ledger.claim(2, 0), Err(ClaimRefusal::Claimed));
    ledger.mark_applied(2, 0);
    assert_eq!(ledger.claim(2, 0), Err(ClaimRefusal::Applied));
    ledger.mark_terminal(2, 1);
    assert_eq!(ledger.claim(2, 1), Err(ClaimRefusal::Applied));
    ledger.fold(5);
    assert_eq!(ledger.claim(4, 7), Err(ClaimRefusal::Applied));
    assert_eq!(ledger.claim(6, 0), Ok(()));
}

#[test]
fn a_released_claim_can_be_claimed_again() {
    let ledger = empty();
    assert_eq!(ledger.claim(1, 3), Ok(()));
    ledger.release_claim(1, 3);
    assert!(!ledger.is_applied(1, 3));
    assert_eq!(ledger.claim(1, 3), Ok(()));
}

#[test]
fn snapshot_names_only_applied_positions() {
    let ledger = empty();
    ledger.claim(4, 0).expect("claim");
    ledger.claim(4, 1).expect("claim");
    ledger.mark_applied(4, 1);
    ledger.mark_terminal(5, 2);
    let (watermark, tail) = ledger.snapshot();
    assert_eq!(watermark, NOT_YET_APPLIED_EPOCH);
    assert_eq!(tail, [(4, 1), (5, 2)].into_iter().collect());
}

#[test]
fn an_empty_ledger_has_no_applied_epoch() {
    assert_eq!(empty().max_applied_epoch(), NOT_YET_APPLIED_EPOCH);
    let folded = CalvinAppliedLedger::new(6, BTreeSet::new());
    assert_eq!(folded.max_applied_epoch(), 6);
}

#[test]
fn an_installed_ledger_replaces_the_previous_one() {
    let ledgers = CalvinAppliedLedgers::default();
    let first = ledgers.install(7, NOT_YET_APPLIED_EPOCH, BTreeSet::new());
    first.mark_applied(1, 0);
    let second = ledgers.install(7, 4, BTreeSet::new());
    let current = ledgers.get(7).expect("ledger");
    assert!(Arc::ptr_eq(&current, &second));
    assert!(current.is_applied(4, 0));
    assert!(ledgers.get(8).is_none());
}

#[test]
fn get_or_create_keeps_an_existing_ledger() {
    let ledgers = CalvinAppliedLedgers::default();
    let recovered = ledgers.install(3, NOT_YET_APPLIED_EPOCH, [(2, 0)].into_iter().collect());
    let used = ledgers.get_or_create(3);
    assert!(Arc::ptr_eq(&recovered, &used));
    assert!(used.is_applied(2, 0));
    let fresh = ledgers.get_or_create(9);
    assert!(!fresh.is_applied(0, 0));
    assert_eq!(ledgers.snapshot_all().len(), 2);
    ledgers.remove(9);
    assert!(ledgers.get(9).is_none());
}
