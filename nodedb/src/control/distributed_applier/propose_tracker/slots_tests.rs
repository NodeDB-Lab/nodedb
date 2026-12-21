use super::*;
use crate::control::distributed_applier::propose_tracker::AppliedWrite;

const WINDOW: Duration = Duration::from_secs(30);

fn waiter(slots: &mut WaiterSlots, log_index: u64, key: u64) -> oneshot::Receiver<ProposeResult> {
    waiter_at(slots, log_index, key, Instant::now())
}

fn waiter_at(
    slots: &mut WaiterSlots,
    log_index: u64,
    key: u64,
    now: Instant,
) -> oneshot::Receiver<ProposeResult> {
    let (tx, rx) = oneshot::channel();
    slots.register(1, log_index, key, tx, now);
    rx
}

/// Once the waiter window passes, an install's keys are released and a
/// waiter in its range gets an unknown outcome, even for a carried key.
#[test]
fn expired_install_keys_are_released_and_answer_unknown() {
    let mut slots = WaiterSlots::new(WINDOW);
    let installed = Instant::now();
    slots.resolve_covered(1, 8, HashSet::from([0xa, 0xb]), 0, installed);

    let mut fresh = waiter_at(&mut slots, 5, 0xa, installed);
    assert!(matches!(
        fresh.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { .. })
    ));

    let later = installed + WINDOW * 2;
    let mut late = waiter_at(&mut slots, 6, 0xb, later);
    assert!(matches!(
        late.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { log_index: 6, .. })
    ));
    let mut late_unkeyed = waiter_at(&mut slots, 7, 0, later);
    assert!(matches!(
        late_unkeyed.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { log_index: 7, .. })
    ));
    let covered = slots.covered.get(&1).expect("coverage kept");
    assert_eq!(covered.keys.capacity(), 0, "the key set is released");
}

/// A stored result past the window releases install keys too, with no
/// register needed.
#[test]
fn a_later_completion_releases_expired_install_keys() {
    let mut slots = WaiterSlots::new(WINDOW);
    let installed = Instant::now();
    slots.resolve_covered(1, 8, HashSet::from([0xa]), 0, installed);
    slots.complete(1, 20, 0, applied(), installed + WINDOW * 2);
    let covered = slots.covered.get(&1).expect("coverage kept");
    assert!(covered.keys.is_empty());
    assert_eq!(covered.complete_from, KEYS_EXPIRED);
}

fn applied() -> ProposeResult {
    Ok(AppliedWrite::new(b"real".to_vec()))
}

/// A follower applies entries nobody on it waits for. Their stored
/// results never grow past the count bound, and age out of the window.
#[test]
fn unclaimed_results_do_not_grow() {
    let mut slots = WaiterSlots::new(WINDOW);
    let start = Instant::now();
    let total = MAX_STORED_RESULTS as u64 + 1000;
    for index in 1..=total {
        slots.complete(1, index, 0, applied(), start);
    }
    assert_eq!(slots.stored_len(), MAX_STORED_RESULTS);

    slots.complete(1, total + 1, 0, applied(), start + WINDOW * 2);
    assert_eq!(slots.stored_len(), 1);
}

/// A result stored before its waiter registered reaches the waiter.
#[test]
fn a_late_register_claims_its_stored_result() {
    let mut slots = WaiterSlots::new(WINDOW);
    slots.complete(1, 5, 0xa, applied(), Instant::now());
    let mut rx = waiter(&mut slots, 5, 0xa);
    let result = rx.try_recv().expect("stored result delivered");
    assert_eq!(result.expect("applied").payload, b"real");
    assert_eq!(slots.stored_len(), 0);
}

/// Under a covering snapshot, a waiter whose key the snapshot carries
/// committed; one whose key it lacks was overwritten and never commits.
#[test]
fn covered_waiters_are_answered_by_their_key() {
    let mut slots = WaiterSlots::new(WINDOW);
    let mut committed = waiter(&mut slots, 5, 0xa);
    let mut overwritten = waiter(&mut slots, 6, 0xb);
    slots.resolve_covered(1, 7, HashSet::from([0xa]), 0, Instant::now());

    assert!(matches!(
        committed.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { log_index: 5, .. })
    ));
    assert!(matches!(
        overwritten.try_recv().expect("answered"),
        Err(crate::Error::RetryableLeaderChange { log_index: 6, .. })
    ));

    let mut late_committed = waiter(&mut slots, 4, 0xa);
    assert!(matches!(
        late_committed.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { .. })
    ));
    let mut late_overwritten = waiter(&mut slots, 3, 0xc);
    assert!(matches!(
        late_overwritten.try_recv().expect("answered"),
        Err(crate::Error::RetryableLeaderChange { .. })
    ));
}

/// A snapshot whose keys the count bound capped answers an old waiter
/// with an unknown outcome, and a waiter at a complete index exactly.
#[test]
fn a_capped_snapshot_answers_old_waiters_with_an_unknown_outcome() {
    let mut slots = WaiterSlots::new(WINDOW);
    let mut old = waiter(&mut slots, 3, 0xa);
    let mut committed = waiter(&mut slots, 6, 0xb);
    let mut overwritten = waiter(&mut slots, 7, 0xc);
    // Keys complete from index 5: the cap dropped everything below it.
    slots.resolve_covered(1, 8, HashSet::from([0xb]), 5, Instant::now());

    assert!(matches!(
        old.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { log_index: 3, .. })
    ));
    assert!(matches!(
        committed.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { log_index: 6, .. })
    ));
    assert!(matches!(
        overwritten.try_recv().expect("answered"),
        Err(crate::Error::RetryableLeaderChange { log_index: 7, .. })
    ));

    let mut late_old = waiter(&mut slots, 4, 0xd);
    assert!(matches!(
        late_old.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { .. })
    ));
    // A carried key proves the commit even below the gap.
    let mut late_carried = waiter(&mut slots, 2, 0xb);
    assert!(matches!(
        late_carried.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { .. })
    ));
}

/// An entry already sent to a core before the install keeps its waiter:
/// its own completion answers it with the real result.
#[test]
fn a_dispatched_entry_keeps_its_waiter_through_an_install() {
    let mut slots = WaiterSlots::new(WINDOW);
    let mut rx = waiter(&mut slots, 5, 0xa);
    slots.note_dispatched(1, 5);
    slots.resolve_covered(1, 7, HashSet::from([0xa]), 0, Instant::now());
    assert!(rx.try_recv().is_err(), "the install must not answer it");

    assert!(slots.complete(1, 5, 0xa, applied(), Instant::now()));
    slots.note_concluded(1, 5);
    let result = rx.try_recv().expect("real result delivered");
    assert_eq!(result.expect("applied").payload, b"real");
}

/// A skipped covered entry answers its own waiter by the entry's key.
#[test]
fn a_skipped_covered_entry_answers_by_its_own_key() {
    let mut slots = WaiterSlots::new(WINDOW);
    let mut own = waiter(&mut slots, 5, 0xa);
    assert!(slots.complete_covered(1, 5, 0xa));
    assert!(matches!(
        own.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { .. })
    ));

    let mut replaced = waiter(&mut slots, 6, 0xa);
    assert!(slots.complete_covered(1, 6, 0xb));
    assert!(matches!(
        replaced.try_recv().expect("answered"),
        Err(crate::Error::RetryableLeaderChange { .. })
    ));

    assert!(!slots.complete_covered(1, 7, 0xc));
    assert_eq!(slots.stored_len(), 0, "no waiter, nothing stored");
}
