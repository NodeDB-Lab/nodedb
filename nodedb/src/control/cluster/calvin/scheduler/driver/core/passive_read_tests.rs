use std::collections::BTreeMap;

use nodedb_cluster::calvin::types::{
    DependentReadSpec, EngineKeySet, PassiveReadKey, SchedulerInput, SortedVec,
};
use nodedb_cluster::calvin::{CalvinCompletionRegistry, SequencerEntry};

use super::*;
use crate::bridge::dispatch::CoreChannelDataSide;
use crate::bridge::envelope::{ErrorCode, Payload, StageVote};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    CapturingProposer, lead_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, test_coll_vshard,
};

/// A dependent txn that writes vShard `active` only, and reads `items`
/// on the scheduler's own vShard.
fn passive_only_txn(epoch: u64) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, 0);
    let other = (0u32..4096)
        .map(|i| format!("passive_target_{i}"))
        .find(|name| {
            nodedb_types::CollectionKey::from_bare(nodedb_types::DatabaseId::DEFAULT, name)
                .vshard()
                .as_u32()
                != test_coll_vshard()
        })
        .expect("a collection on another vShard");
    std::sync::Arc::make_mut(&mut txn.tx_class).write_set =
        nodedb_cluster::calvin::types::ReadWriteSet::new(vec![EngineKeySet::Document {
            collection: other,
            surrogates: SortedVec::new(vec![1]),
        }]);
    std::sync::Arc::make_mut(&mut txn.tx_class).dependent_reads = Some(DependentReadSpec {
        passive_reads: BTreeMap::from([(
            test_coll_vshard(),
            vec![PassiveReadKey {
                engine_key: EngineKeySet::Kv {
                    collection: "test_coll".to_owned(),
                    keys: SortedVec::new(vec![b"k".to_vec()]),
                },
            }],
        )]),
        expected: BTreeMap::new(),
    });
    std::sync::Arc::make_mut(&mut txn.tx_class)
        .restore_derived()
        .expect("a derivable class");
    txn
}

fn leader() -> (
    Scheduler,
    tempfile::TempDir,
    CoreChannelDataSide,
    Arc<CapturingProposer>,
) {
    let registry = CalvinCompletionRegistry::new_detached();
    let (mut scheduler, dir, data_side) =
        build_test_scheduler_with_data_side(test_coll_vshard(), registry);
    let proposer = CapturingProposer::accepting();
    scheduler.sequencer_proposer = proposer.clone();
    lead_data_group(&mut scheduler);
    (scheduler, dir, data_side, proposer)
}

/// The request id of the passive read the Data Plane received.
fn passive_read_request(data_side: &mut CoreChannelDataSide) -> Option<crate::types::RequestId> {
    let mut found = None;
    while let Ok(request) = data_side.request_rx.try_pop() {
        if matches!(
            request.inner.plan,
            PhysicalPlan::Meta(MetaOp::CalvinExecutePassive { .. })
        ) {
            found = Some(request.inner.request_id);
        }
    }
    found
}

fn answer(request_id: crate::types::RequestId, status: Status) -> Response {
    Response {
        request_id,
        status,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(
            zerompk::to_msgpack_vec(&Vec::<(
                nodedb_physical::physical_plan::meta::PassiveReadKeyId,
                nodedb_types::Value,
            )>::new())
            .expect("encode"),
        ),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: (status == Status::Error).then(|| {
            Box::new(ErrorCode::Internal {
                detail: "read failed".into(),
            })
        }),
        stage_vote: (status == Status::Ok).then_some(StageVote::Commit),
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A passive-only vShard dispatches its read under the txn's locks and
/// votes commit on a successful answer.
#[tokio::test]
async fn a_passive_only_vshard_reads_then_votes_commit() {
    let (mut scheduler, _dir, mut data_side, proposer) = leader();
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(passive_only_txn(70))));
    let txn_id = TxnId::new(70, 0);
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::ReadingPassive)
    );
    let request_id = passive_read_request(&mut data_side).expect("the passive read");

    scheduler.handle_completion(txn_id, request_id, Some(answer(request_id, Status::Ok)));

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
    assert!(proposer.accepted().iter().any(|entry| matches!(
        entry,
        SequencerEntry::Vote {
            epoch: 70,
            position: 0,
            ..
        }
    )));
}

/// A failed passive read votes abort on a passive-only vShard.
#[tokio::test]
async fn a_failed_passive_read_votes_abort() {
    let (mut scheduler, _dir, mut data_side, proposer) = leader();
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(passive_only_txn(71))));
    let txn_id = TxnId::new(71, 0);
    let request_id = passive_read_request(&mut data_side).expect("the passive read");

    scheduler.handle_completion(txn_id, request_id, Some(answer(request_id, Status::Error)));

    assert!(proposer.accepted().iter().any(|entry| matches!(
        entry,
        SequencerEntry::AbortVote {
            epoch: 71,
            reason: AbortReason::ParticipantError,
            ..
        }
    )));
}

/// A passive read the core refused with a typed error, as the core
/// answers a failed read.
fn refused_answer(request_id: crate::types::RequestId) -> Response {
    let mut response = answer(request_id, Status::Error);
    response.error_code = Some(Box::new(ErrorCode::DataException {
        detail: "the stored item does not read".into(),
    }));
    response.stage_vote = Some(StageVote::ParticipantError);
    response
}

/// The `(reason, carries a refusal)` of every abort vote `proposer`
/// accepted.
fn abort_votes(proposer: &CapturingProposer) -> Vec<(AbortReason, bool)> {
    proposer
        .accepted()
        .into_iter()
        .filter_map(|entry| match entry {
            SequencerEntry::AbortVote {
                reason, refusal, ..
            } => Some((reason, refusal.is_some())),
            _ => None,
        })
        .collect()
}

/// A passive-only vShard whose read fails votes abort with the read's
/// error as its refusal, so the verdict reports it.
#[tokio::test]
async fn a_failed_passive_read_votes_abort_with_its_error() {
    let (mut scheduler, _dir, mut data_side, proposer) = leader();
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(passive_only_txn(74))));
    let txn_id = TxnId::new(74, 0);
    let request_id = passive_read_request(&mut data_side).expect("the passive read");

    scheduler.handle_completion(txn_id, request_id, Some(refused_answer(request_id)));

    assert_eq!(
        abort_votes(&proposer),
        vec![(AbortReason::ParticipantError, true)]
    );
}

/// A vShard both passive and active whose read fails parks with the
/// read's error as its refusal, and opens no barrier.
#[tokio::test]
async fn a_failed_read_on_a_passive_and_active_vshard_votes_with_its_error() {
    let (mut scheduler, _dir, mut data_side, proposer) = leader();
    let mut txn = make_local_write_txn(75, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).dependent_reads = Some(DependentReadSpec {
        passive_reads: BTreeMap::from([(test_coll_vshard(), Vec::new())]),
        expected: BTreeMap::new(),
    });
    std::sync::Arc::make_mut(&mut txn.tx_class)
        .restore_derived()
        .expect("a derivable class");
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    let txn_id = TxnId::new(75, 0);
    let request_id = passive_read_request(&mut data_side).expect("the passive read");

    scheduler.handle_completion(txn_id, request_id, Some(refused_answer(request_id)));

    assert!(!scheduler.dependent_barrier.contains_key(&txn_id));
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::AwaitingVerdict)
    );
    assert_eq!(
        abort_votes(&proposer),
        vec![(AbortReason::ParticipantError, true)]
    );
}

/// A vShard both passive and active opens its barrier once its own read
/// answered. The barrier waits for its own result through the log.
#[tokio::test]
async fn a_passive_and_active_vshard_opens_its_barrier_after_reading() {
    let (mut scheduler, _dir, mut data_side, _proposer) = leader();
    let mut txn = make_local_write_txn(72, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).dependent_reads = Some(DependentReadSpec {
        passive_reads: BTreeMap::from([(test_coll_vshard(), Vec::new())]),
        expected: BTreeMap::new(),
    });
    std::sync::Arc::make_mut(&mut txn.tx_class)
        .restore_derived()
        .expect("a derivable class");
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    let txn_id = TxnId::new(72, 0);
    let request_id = passive_read_request(&mut data_side).expect("the passive read");

    scheduler.handle_completion(txn_id, request_id, Some(answer(request_id, Status::Ok)));

    assert!(!scheduler.pending.contains_key(&txn_id));
    assert!(scheduler.dependent_barrier.contains_key(&txn_id));
}

/// A leader that loses the vShard while its passive read runs follows
/// the txn with the slice's own write scope. A COMMIT verdict then waits
/// for the slice's redo, and the position stays unapplied until it
/// installs. With the passive read's empty scope, the follower ended the
/// COMMIT with no entry, marked the position applied, and skipped the
/// redo the next leader proposed.
#[tokio::test]
async fn a_demoted_passive_and_active_leader_waits_for_the_redo() {
    let (mut scheduler, _dir, mut data_side, _proposer) = leader();
    let mut txn = make_local_write_txn(73, 0);
    std::sync::Arc::make_mut(&mut txn.tx_class).dependent_reads = Some(DependentReadSpec {
        passive_reads: BTreeMap::from([(test_coll_vshard(), Vec::new())]),
        expected: BTreeMap::new(),
    });
    std::sync::Arc::make_mut(&mut txn.tx_class)
        .restore_derived()
        .expect("a derivable class");
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(txn)));
    let txn_id = TxnId::new(73, 0);
    assert!(passive_read_request(&mut data_side).is_some());
    assert!(
        scheduler
            .pending
            .get(&txn_id)
            .is_some_and(|pending| pending.scope.writes),
        "the passive read holds the slice's write scope"
    );

    scheduler.demote("the test moves the vShard's leadership");
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    scheduler.resume_on_verdict(txn_id, true);

    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following),
        "a COMMIT for a write slice waits for its redo"
    );
    assert!(
        !scheduler.ledger.is_applied(73, 0),
        "the position stays unapplied, so the redo installs"
    );
}
