use super::*;
use crate::control::distributed_applier::proposal_ledger::PROPOSAL_LEDGER_CAPACITY;

#[test]
fn a_copy_of_an_in_flight_proposal_is_decided_once_the_first_concludes() {
    let tracker = ProposeTracker::new();
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    gate.open(42);
    assert!(gate.in_flight(42));
    assert!(!gate.skip_duplicate(&tracker, 1, 9, 42));

    let step = gate.conclude(
        42,
        true,
        EntryOutcome::Applied {
            durable: true,
            result: Some(Ok(AppliedWrite::new(Vec::new()))),
        },
    );
    assert_eq!(step, Settlement::Settles(PrefixStep::Record(true)));
    assert!(!gate.in_flight(42));
    assert!(gate.skip_duplicate(&tracker, 1, 9, 42));
}

#[test]
fn a_failed_first_copy_leaves_the_second_copy_to_apply() {
    let tracker = ProposeTracker::new();
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    gate.open(7);
    let step = gate.conclude(
        7,
        true,
        EntryOutcome::Applied {
            durable: false,
            result: None,
        },
    );
    assert_eq!(step, Settlement::Settles(PrefixStep::Record(false)));
    assert!(!gate.in_flight(7));
    assert!(!gate.skip_duplicate(&tracker, 1, 9, 7));
}

/// An entry an installed snapshot's cut covers extends the durable
/// prefix, and a later copy of its proposal never applies.
#[test]
fn a_cut_covered_entry_extends_the_prefix_and_skips_a_later_copy() {
    let tracker = ProposeTracker::new();
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    let step = gate.conclude(11, false, EntryOutcome::Covered);
    assert_eq!(step, Settlement::Settles(PrefixStep::Record(true)));
    assert!(!EntryOutcome::Covered.wrote_rows());
    assert!(gate.skip_duplicate(&tracker, 1, 14, 11));
}

/// A held entry closes its in-flight copy and records no outcome, so a
/// later copy of its proposal is not skipped as applied.
#[test]
fn a_held_entry_holds_its_lane_and_records_no_outcome() {
    let tracker = ProposeTracker::new();
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    gate.open(9);
    let held = EntryOutcome::Held {
        reason: HoldReason::BodyMissing,
    };
    assert!(!held.wrote_rows());
    let step = gate.conclude(9, true, held);
    assert_eq!(step, Settlement::Holds(HoldReason::BodyMissing));
    assert!(!gate.in_flight(9));
    assert!(!gate.skip_duplicate(&tracker, 1, 12, 9));

    gate.note_covered(9);
    assert!(gate.skip_duplicate(&tracker, 1, 12, 9));
}

/// A repeat reports what its first copy wrote, so a repeat that stages
/// its change events again carries the first copy's tenant mark.
#[test]
fn a_repeat_reports_what_its_first_copy_wrote_and_extends_the_prefix() {
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    assert!(EntryOutcome::Repeat { wrote_rows: true }.wrote_rows());
    assert!(!EntryOutcome::Repeat { wrote_rows: false }.wrote_rows());
    gate.open(5);
    let step = gate.conclude(5, true, EntryOutcome::Repeat { wrote_rows: true });
    assert_eq!(step, Settlement::Settles(PrefixStep::Record(true)));
    assert!(!gate.in_flight(5));
}

/// An entry whose change events did not stage holds its lane.
#[test]
fn an_entry_without_its_change_events_holds_its_lane() {
    let mut gate = ProposalGate::new(ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    let held = EntryOutcome::Held {
        reason: HoldReason::ChangesUnstaged,
    };
    assert_eq!(
        gate.conclude(6, false, held),
        Settlement::Holds(HoldReason::ChangesUnstaged)
    );
    assert_eq!(HoldReason::ChangesUnstaged.as_str(), "changes_unstaged");
}
