use std::time::{Duration, Instant};

use nodedb_cluster::calvin::{CalvinCompletionRegistry, VerdictOutcome};

use super::super::fixtures::{
    FROZEN_TXN as TXN, frozen_leader as leader, image_rows, sequence_next, stored_plan_zero,
    stores_frozen_reply,
};
use super::*;
use crate::bridge::envelope::{ErrorCode, StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    error_response, staged_response, test_coll_vshard,
};

fn holds(scheduler: &Scheduler) -> bool {
    stores_frozen_reply(scheduler, TXN)
}

/// The txn's COMMIT verdict, as the sequencer log applies it.
fn commit_verdict(registry: &CalvinCompletionRegistry) {
    registry.note_verdict(
        nodedb_cluster::calvin::TxnId::new(TXN.epoch, TXN.position),
        VerdictOutcome::Commit,
    );
}

/// An earlier leader voted commit and its frozen reply is stored. This
/// leader's stage failed, and the COMMIT verdict restages the txn. The
/// restage reads the stored reply: it votes and resolves, evaluates
/// nothing, and draws no sequence value.
#[tokio::test]
async fn a_restage_after_commit_reads_the_stored_reply() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) = leader(&registry);
    frozen_replies::store(
        scheduler.shared.credentials.catalog(),
        &stored_plan_zero(test_coll_vshard(), TXN),
    )
    .expect("an earlier leader's reply is stored");
    scheduler.resolve_staged_commit(
        TXN,
        &error_response(ErrorCode::Internal {
            detail: "stage failed".to_string(),
        }),
    );
    commit_verdict(&registry);
    scheduler.resume_on_verdict(TXN, true);
    assert_eq!(
        scheduler.pending.get(&TXN).map(|p| p.commit_state),
        Some(CommitState::AwaitingRestage)
    );
    if let Some(restage) = scheduler.restages.get_mut(&TXN) {
        // no-determinism: test-only backoff end in the past.
        restage.due = Some(Instant::now() - Duration::from_millis(1));
    }
    scheduler.restage_due();
    let pending = scheduler.pending.get_mut(&TXN).expect("staged again");
    assert_eq!(pending.commit_state, CommitState::Staged);
    pending.returning.images.insert(0, image_rows(2));

    scheduler.resolve_staged_commit(TXN, &staged_response(Status::Ok, Some(StageVote::Commit)));

    let pending = scheduler.pending.get(&TXN).expect("resolving");
    assert_eq!(pending.commit_state, CommitState::AwaitingRedoResolve);
    assert_eq!(pending.returning.evaluating, None, "nothing evaluates");
    assert!(pending.returning.frozen.is_empty());
    assert_eq!(
        sequence_next(&scheduler.shared, "s"),
        1,
        "the registry drew no value"
    );
    assert!(holds(&scheduler), "the stored reply stays for the install");
}

/// The stall tick proposes an entry the log does not hold again.
#[tokio::test]
async fn a_refused_proposal_is_proposed_again_on_the_stall_tick() {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) = leader(&registry);
    let pending = scheduler.pending.get_mut(&TXN).expect("staged");
    pending.returning.images.insert(0, image_rows(1));
    scheduler.resolve_staged_commit(TXN, &staged_response(Status::Ok, Some(StageVote::Commit)));
    scheduler.settle_returning_eval().await;
    let owed = scheduler
        .pending
        .get_mut(&TXN)
        .and_then(|pending| pending.returning.frozen_entry.as_mut())
        .expect("an owed entry");
    owed.proposed = None;

    scheduler.retry_frozen_proposals();

    assert!(
        scheduler
            .pending
            .get(&TXN)
            .and_then(|pending| pending.returning.frozen_entry.as_ref())
            .and_then(|owed| owed.proposed)
            .is_some(),
        "the entry is in the log again"
    );
}
