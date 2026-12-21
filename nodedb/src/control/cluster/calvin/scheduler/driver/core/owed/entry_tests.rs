use nodedb_cluster::calvin::AbortReason;

use super::*;

fn progress() -> ParticipantProgress {
    ParticipantProgress {
        voted: false,
        acked: false,
        has_verdict: false,
    }
}

const ALL_KINDS: [OwedKind; 2] = [OwedKind::Vote, OwedKind::CompletionAck];

#[test]
fn nothing_is_applied_while_the_registry_shows_no_effect() {
    for kind in ALL_KINDS {
        assert!(!kind.is_applied(Some(progress()), true), "{kind:?}");
    }
}

#[test]
fn each_kind_is_applied_once_its_own_effect_shows() {
    let voted = ParticipantProgress {
        voted: true,
        ..progress()
    };
    let acked = ParticipantProgress {
        acked: true,
        ..progress()
    };
    assert!(OwedKind::Vote.is_applied(Some(voted), false));
    assert!(!OwedKind::CompletionAck.is_applied(Some(voted), false));
    assert!(OwedKind::CompletionAck.is_applied(Some(acked), false));
    assert!(!OwedKind::Vote.is_applied(Some(acked), false));
}

#[test]
fn a_stored_verdict_settles_the_vote_only() {
    let decided = ParticipantProgress {
        has_verdict: true,
        ..progress()
    };
    assert!(OwedKind::Vote.is_applied(Some(decided), false));
    assert!(!OwedKind::CompletionAck.is_applied(Some(decided), false));
}

#[test]
fn a_removed_entry_settles_every_kind_only_after_it_was_seen() {
    for kind in ALL_KINDS {
        assert!(kind.is_applied(None, true), "{kind:?}");
        assert!(!kind.is_applied(None, false), "{kind:?}");
    }
}

#[test]
fn a_vote_proposal_carries_its_abort_reason() {
    let txn = TxnId::new(3, 4);
    assert!(matches!(
        SchedulerProposal::Vote { abort: None }.entry(txn, 9, 1),
        SequencerEntry::Vote {
            epoch: 3,
            position: 4,
            vshard: 9
        }
    ));
    assert!(matches!(
        SchedulerProposal::Vote {
            abort: Some(AbortReason::SerializationConflict.into())
        }
        .entry(txn, 9, 1),
        SequencerEntry::AbortVote {
            epoch: 3,
            position: 4,
            vshard: 9,
            reason: AbortReason::SerializationConflict,
            refusal: None,
        }
    ));
    assert!(matches!(
        SchedulerProposal::Vote {
            abort: Some(AbortReason::PlanRejected.into())
        }
        .entry(txn, 9, 1),
        SequencerEntry::AbortVote {
            reason: AbortReason::PlanRejected,
            ..
        }
    ));
}

#[test]
fn a_vote_proposal_carries_its_refusal() {
    assert_eq!(
        SchedulerProposal::Vote {
            abort: Some(AbortCause::refused(vec![1, 2]))
        }
        .entry(TxnId::new(3, 5), 9, 1),
        SequencerEntry::AbortVote {
            epoch: 3,
            position: 5,
            vshard: 9,
            reason: AbortReason::ParticipantError,
            refusal: Some(vec![1, 2]),
        }
    );
}
