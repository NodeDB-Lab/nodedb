use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_cluster::calvin::{ParticipantVote, SequencerEntry};

use super::*;
use crate::bridge::envelope::{StageVote, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, elect_data_group_leader,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler, make_sequenced_txn, scheduler_with_pending, spawn_scheduler_loop,
    staged_pending, staged_response,
};
use crate::control::cluster::calvin::scheduler::driver::types::CommitState;
use crate::control::cluster::calvin::scheduler::metrics::sequencer_propose_kind;

const VSHARD: u32 = 7;

fn retries(scheduler: &Scheduler, kind: usize) -> u64 {
    scheduler.metrics.sequencer_propose_retry_counts[kind].load(Ordering::Relaxed)
}

/// The leader's vote survives two refused proposals, then stops being
/// proposed once the tally holds it.
#[tokio::test]
async fn staged_leader_vote_is_reproposed_until_the_tally_shows_it() {
    let (mut scheduler, _dir) = build_test_scheduler(VSHARD);
    let proposer = CapturingProposer::failing_first(2);
    scheduler.sequencer_proposer = proposer.clone();
    elect_data_group_leader(&scheduler);
    let txn_id = TxnId::new(20, 1);
    scheduler.registry.seed_expected(cluster_txn_id(txn_id), 2);
    scheduler
        .pending
        .insert(txn_id, staged_pending(make_sequenced_txn(20, 1), txn_id));

    scheduler.resolve_staged_commit(
        txn_id,
        &staged_response(Status::Ok, Some(StageVote::Commit)),
    );
    assert_eq!(proposer.attempt_count(), 1, "the first proposal is refused");

    scheduler.retry_owed_sequencer_entries();
    assert_eq!(proposer.attempt_count(), 2, "the second is refused too");
    assert!(proposer.accepted().is_empty());

    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.accepted(),
        vec![SequencerEntry::Vote {
            epoch: 20,
            position: 1,
            vshard: VSHARD,
        }]
    );

    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.attempt_count(),
        3,
        "an accepted entry gets one tick to apply"
    );
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.attempt_count(),
        4,
        "an accepted entry that did not apply is proposed again"
    );

    scheduler
        .registry
        .note_vote(cluster_txn_id(txn_id), VSHARD, ParticipantVote::Commit);
    scheduler.retry_owed_sequencer_entries();
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.attempt_count(),
        4,
        "an applied vote is not proposed"
    );
    assert!(scheduler.owed.is_empty());
    assert_eq!(retries(&scheduler, sequencer_propose_kind::VOTE), 3);
}

/// The completion ack stays owed after the txn leaves `pending`, and
/// stops being proposed once the registry records it.
#[tokio::test]
async fn completion_ack_is_reproposed_until_the_registry_records_it() {
    let txn_id = TxnId::new(21, 0);
    let (mut scheduler, _dir) = scheduler_with_pending(txn_id, CommitState::AwaitingDrop);
    let proposer = CapturingProposer::failing_first(1);
    scheduler.sequencer_proposer = proposer.clone();
    // Only the vShard's group leader proposes the ack.
    elect_data_group_leader(&scheduler);
    scheduler.registry.seed_expected(cluster_txn_id(txn_id), 2);

    scheduler.finish_drop(txn_id, &staged_response(Status::Ok, None));
    assert!(!scheduler.pending.contains_key(&txn_id));
    assert_eq!(proposer.attempt_count(), 1, "the first proposal is refused");

    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.accepted(),
        vec![SequencerEntry::CompletionAck {
            epoch: 21,
            position: 0,
            vshard_id: VSHARD,
            result: Vec::new(),
            from_node: scheduler.shared.node_id,
        }]
    );
    scheduler.retry_owed_sequencer_entries();
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(proposer.attempt_count(), 3);

    scheduler
        .registry
        .note_completion_ack(cluster_txn_id(txn_id), VSHARD);
    scheduler.retry_owed_sequencer_entries();
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(
        proposer.attempt_count(),
        3,
        "an applied ack is not proposed"
    );
    assert!(scheduler.owed.is_empty());
    assert_eq!(
        retries(&scheduler, sequencer_propose_kind::COMPLETION_ACK),
        2
    );
}

/// The registry evicts a txn's entry once it is terminal. An owed entry
/// for such a txn is settled, not proposed again.
#[tokio::test]
async fn entry_for_an_evicted_txn_is_settled() {
    let (mut scheduler, _dir) = build_test_scheduler(VSHARD);
    let proposer = CapturingProposer::failing_first(1);
    scheduler.sequencer_proposer = proposer.clone();
    elect_data_group_leader(&scheduler);
    scheduler.registry.set_waiterless_ttl(Duration::ZERO);
    let txn_id = TxnId::new(22, 0);
    let _outcome = scheduler
        .registry
        .register_completion(cluster_txn_id(txn_id), 1);

    scheduler.propose_sequencer_entry(
        txn_id,
        SchedulerProposal::CompletionAck { result: Vec::new() },
    );
    scheduler.registry.note_verdict(
        cluster_txn_id(txn_id),
        nodedb_cluster::calvin::VerdictOutcome::Commit,
    );
    scheduler
        .registry
        .note_completion_ack(cluster_txn_id(txn_id), VSHARD);
    assert_eq!(scheduler.participant_progress(txn_id), None);

    scheduler.retry_owed_sequencer_entries();
    assert_eq!(proposer.attempt_count(), 1);
    assert!(scheduler.owed.is_empty());
}

/// A replica that does not lead the vShard's group proposes no ack. It
/// keeps the ack owed, so it proposes it if it comes to lead first.
#[tokio::test]
async fn a_replica_that_does_not_lead_proposes_no_ack() {
    let (mut scheduler, _dir) = build_test_scheduler(VSHARD);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    let txn_id = TxnId::new(25, 0);

    scheduler.propose_sequencer_entry(
        txn_id,
        SchedulerProposal::CompletionAck { result: Vec::new() },
    );
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(proposer.attempt_count(), 0);
    assert_eq!(scheduler.owed.len(), 1);

    elect_data_group_leader(&scheduler);
    scheduler.retry_owed_sequencer_entries();
    assert_eq!(proposer.attempt_count(), 1);
}

/// A txn this node never seeded keeps its entry owed: a missing registry
/// entry that was never seen does not settle it.
#[tokio::test]
async fn entry_for_an_unseeded_txn_stays_owed() {
    let (mut scheduler, _dir) = build_test_scheduler(VSHARD);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    elect_data_group_leader(&scheduler);
    let txn_id = TxnId::new(23, 0);

    scheduler.propose_sequencer_entry(
        txn_id,
        SchedulerProposal::Vote {
            abort: Some(nodedb_cluster::calvin::AbortReason::PlanRejected.into()),
        },
    );
    scheduler.retry_owed_sequencer_entries();
    scheduler.retry_owed_sequencer_entries();

    assert_eq!(proposer.attempt_count(), 2);
    assert_eq!(scheduler.owed.len(), 1);
}

/// The run loop's stall tick drives the retry.
#[tokio::test]
async fn run_loop_reproposes_a_refused_entry_on_the_stall_tick() {
    let (mut scheduler, _dir) = build_test_scheduler(VSHARD);
    let proposer = CapturingProposer::failing_first(1);
    scheduler.sequencer_proposer = proposer.clone();
    elect_data_group_leader(&scheduler);
    scheduler.propose_sequencer_entry(
        TxnId::new(24, 0),
        SchedulerProposal::Vote {
            abort: Some(nodedb_cluster::calvin::AbortReason::PlanRejected.into()),
        },
    );
    assert!(proposer.accepted().is_empty());

    let running = spawn_scheduler_loop(scheduler);
    let accepted = tokio::time::timeout(Duration::from_secs(5), async {
        while proposer.accepted().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    running.stop().await;

    assert!(accepted.is_ok(), "the stall tick proposes the entry again");
}
