use super::*;
use crate::control::distributed_applier::propose_tracker::AppliedWrite;

#[test]
fn propose_tracker_register_and_complete() {
    let tracker = ProposeTracker::new();
    let mut rx = tracker.register(1, 5, 0xdead_beef);

    // The waiter receives the payload the apply answered.
    assert!(tracker.complete(1, 5, 0xdead_beef, Ok(AppliedWrite::new(b"result".to_vec())),));

    let result = rx.try_recv().unwrap().unwrap();
    assert_eq!(result.payload, b"result");
}

#[test]
fn propose_tracker_no_waiter_returns_false() {
    let tracker = ProposeTracker::new();
    assert!(!tracker.complete(1, 99, 0, Ok(AppliedWrite::new(Vec::new()))));
}

#[test]
fn propose_tracker_key_mismatch_surfaces_retryable_leader_change() {
    let tracker = ProposeTracker::new();
    let mut rx = tracker.register(1, 5, 0xaaaa);

    // A different proposer's entry committed at the same (group_id,
    // log_index); waiter must see RetryableLeaderChange, not its result.
    assert!(tracker.complete(
        1,
        5,
        0xbbbb,
        Ok(AppliedWrite::new(b"other-proposers-payload".to_vec())),
    ));

    match rx.try_recv().unwrap() {
        Err(crate::Error::RetryableLeaderChange {
            group_id,
            log_index,
        }) => {
            assert_eq!(group_id, 1);
            assert_eq!(log_index, 5);
        }
        other => panic!("expected RetryableLeaderChange, got {other:?}"),
    }
}

#[test]
fn propose_tracker_zero_applied_key_passes_through_explicit_error() {
    // applied_key = 0 (leader-change no-op) must forward the explicit
    // RetryableLeaderChange, not be treated as a key mismatch.
    let tracker = ProposeTracker::new();
    let mut rx = tracker.register(1, 5, 0xaaaa);
    assert!(tracker.complete(
        1,
        5,
        0,
        Err(crate::Error::RetryableLeaderChange {
            group_id: 1,
            log_index: 5,
        }),
    ));
    assert!(matches!(
        rx.try_recv().unwrap(),
        Err(crate::Error::RetryableLeaderChange { .. })
    ));
}

/// The keys a leader carries in its snapshot decide each covered waiter
/// on the follower that installs it: a committed proposal gets
/// `CommittedResultUnavailable`, an overwritten one `RetryableLeaderChange`.
#[test]
fn snapshot_keys_decide_covered_waiters() {
    let leader = ProposeTracker::new();
    leader.note_committed(1, [(5, 0xa), (6, 0xc), (9, 0xd)]);
    let carried = leader.committed_keys_through(1, 7);
    assert_eq!(carried.keys, vec![(5, 0xa), (6, 0xc)]);
    assert_eq!(carried.complete_from, 5, "first index this leader saw");

    let follower = ProposeTracker::new();
    let mut committed = follower.register(1, 5, 0xa);
    let mut overwritten = follower.register(1, 6, 0xb);
    let mut unknown = follower.register(1, 4, 0xe);
    follower.restore_committed_keys(1, &carried.keys, carried.complete_from);
    follower.resolve_covered(1, 7);

    assert!(matches!(
        committed.try_recv().expect("answered"),
        Err(crate::Error::CommittedResultUnavailable { log_index: 5, .. })
    ));
    assert!(matches!(
        overwritten.try_recv().expect("answered"),
        Err(crate::Error::RetryableLeaderChange { log_index: 6, .. })
    ));
    assert!(matches!(
        unknown.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { log_index: 4, .. })
    ));
    assert_eq!(follower.take_restored_keys(), vec![0xa, 0xc]);
}

/// An install that restored no keys, an empty stub, leaves every covered
/// waiter's outcome unknown.
#[test]
fn a_stub_install_leaves_covered_outcomes_unknown() {
    let tracker = ProposeTracker::new();
    let mut rx = tracker.register(1, 5, 0xa);
    tracker.resolve_covered(1, 7);
    assert!(matches!(
        rx.try_recv().expect("answered"),
        Err(crate::Error::ProposalOutcomeUnknown { log_index: 5, .. })
    ));
    assert!(tracker.take_restored_keys().is_empty());
}
