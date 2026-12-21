use nodedb_cluster::calvin::SequencerEntry;
use nodedb_cluster::calvin::types::SchedulerInput;

use super::super::fixtures::{
    apply_frozen_reply, contract, create_sequence, image_rows, nextval, sequence_next,
    with_contract,
};
use super::*;
use crate::bridge::envelope::{StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, lead_data_group, step_down_from_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, staged_response, test_coll_vshard,
};

/// Stage `txn_id` with two image rows, answer it with a commit stage
/// vote, and wait for its evaluation.
async fn stage_and_evaluate(scheduler: &mut Scheduler, txn_id: TxnId) {
    let pending = scheduler.pending.get_mut(&txn_id).expect("staged");
    assert_eq!(pending.returning.plan_indexes, vec![0]);
    pending.returning.images.insert(0, image_rows(2));
    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );
    scheduler.settle_returning_eval().await;
}

fn frozen_payload(scheduler: &Scheduler, txn_id: TxnId) -> Vec<u8> {
    scheduler
        .pending
        .get(&txn_id)
        .and_then(|pending| pending.returning.frozen.get(&0))
        .map(|reply| reply.payload.clone())
        .expect("a frozen reply for plan 0")
}

fn commit_vote() -> SequencerEntry {
    SequencerEntry::Vote {
        epoch: 3,
        position: 0,
        vshard: test_coll_vshard(),
    }
}

/// The leader evaluates and proposes its frozen-reply entry, then loses
/// its leadership before the entry applies. It stages the txn again
/// once it leads again, before any verdict. The second evaluation
/// replays the transcript: it draws no new value and freezes the same
/// reply. The vote waits for the stored reply.
#[tokio::test]
async fn a_same_leader_restage_replays_without_a_new_nextval() {
    let registry = nodedb_cluster::calvin::CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    create_sequence(&scheduler.shared, "s");
    let txn_id = TxnId::new(3, 0);
    let txn = with_contract(make_local_write_txn(3, 0), contract(vec![nextval("s")], 10));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));

    stage_and_evaluate(&mut scheduler, txn_id).await;
    let first = frozen_payload(&scheduler, txn_id);
    assert!(
        proposer.accepted().is_empty(),
        "the vote waits for the entry"
    );

    step_down_from_data_group(&scheduler);
    scheduler.refresh_role();
    let pending = scheduler.pending.get(&txn_id).expect("held");
    assert_eq!(pending.commit_state, CommitState::Following);
    assert!(
        pending.returning.frozen.is_empty() && pending.returning.frozen_entry.is_none(),
        "a follower holds no frozen state"
    );
    lead_data_group(&mut scheduler);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Staged),
        "the new term stages the txn again"
    );

    stage_and_evaluate(&mut scheduler, txn_id).await;
    assert_eq!(frozen_payload(&scheduler, txn_id), first);
    apply_frozen_reply(&scheduler, txn_id);
    scheduler.vote_stored_frozen_replies();
    assert_eq!(proposer.accepted(), vec![commit_vote()]);
    assert_eq!(
        sequence_next(&scheduler.shared, "s"),
        3,
        "two rows drew two values, once"
    );
    assert!(scheduler.returning_evals.holds(txn_id));
}

/// The leader proposes the frozen replies to its data group before it
/// votes, and votes commit once the entry applies here.
#[tokio::test]
async fn the_frozen_entry_is_proposed_before_the_vote() {
    let registry = nodedb_cluster::calvin::CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    create_sequence(&scheduler.shared, "s");
    let txn_id = TxnId::new(3, 0);
    let txn = with_contract(make_local_write_txn(3, 0), contract(vec![nextval("s")], 10));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));

    stage_and_evaluate(&mut scheduler, txn_id).await;
    assert!(
        proposer.accepted().is_empty(),
        "no vote before the entry applies"
    );
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Staged)
    );
    scheduler.vote_stored_frozen_replies();
    assert!(proposer.accepted().is_empty(), "nothing is stored yet");

    let reply = apply_frozen_reply(&scheduler, txn_id);
    assert_eq!((reply.epoch, reply.position), (3, 0));
    assert_eq!(reply.vshard, test_coll_vshard());
    assert_eq!(
        reply
            .plans
            .iter()
            .map(|plan| plan.plan_index)
            .collect::<Vec<_>>(),
        vec![0]
    );
    assert_eq!(reply.plans[0].payload, frozen_payload(&scheduler, txn_id));
    assert_eq!(
        reply.plans[0].sequence_effects,
        vec![
            crate::control::wal_replication::types::FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 1,
            },
            crate::control::wal_replication::types::FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 2,
            },
        ]
    );

    scheduler.vote_stored_frozen_replies();
    assert_eq!(proposer.accepted(), vec![commit_vote()]);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
}

/// A stage of a txn whose frozen reply is stored votes commit at once.
/// It evaluates nothing and draws no value.
#[tokio::test]
async fn a_stage_with_a_stored_reply_votes_without_evaluating() {
    let registry = nodedb_cluster::calvin::CalvinCompletionRegistry::new_detached();
    let (mut scheduler, _dir, _data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    create_sequence(&scheduler.shared, "s");
    let txn_id = TxnId::new(3, 0);
    let txn = with_contract(make_local_write_txn(3, 0), contract(vec![nextval("s")], 10));
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    crate::control::cluster::calvin::scheduler::frozen_replies::store(
        scheduler.shared.credentials.catalog(),
        &super::super::fixtures::stored_plan_zero(test_coll_vshard(), txn_id),
    )
    .expect("store");

    let pending = scheduler.pending.get_mut(&txn_id).expect("staged");
    pending.returning.images.insert(0, image_rows(2));
    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );

    assert_eq!(proposer.accepted(), vec![commit_vote()]);
    let pending = scheduler.pending.get(&txn_id).expect("parked");
    assert_eq!(pending.returning.evaluating, None);
    assert!(pending.returning.frozen.is_empty());
    assert_eq!(sequence_next(&scheduler.shared, "s"), 1, "no value drawn");
}
