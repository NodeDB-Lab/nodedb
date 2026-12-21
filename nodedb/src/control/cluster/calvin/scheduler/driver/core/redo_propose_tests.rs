use nodedb_cluster::calvin::CalvinCompletionRegistry;

use super::*;
use crate::bridge::dispatch::CoreChannelDataSide;
use crate::bridge::envelope::{Payload, Response, Status};
use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
    lead_data_group, step_down_from_data_group,
};
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_sequenced_txn, staged_pending, staged_response,
};
use crate::control::wal_replication::ReplicatedEntry;

const VSHARD: u32 = 7;

/// A leader on [`VSHARD`] with `txn_id` committed and its resolve
/// awaited.
fn resolving_leader(txn_id: TxnId) -> (Scheduler, tempfile::TempDir, CoreChannelDataSide) {
    let (mut scheduler, dir, data_side) =
        build_test_scheduler_with_data_side(VSHARD, CalvinCompletionRegistry::new_detached());
    lead_data_group(&mut scheduler);
    let mut pending = staged_pending(make_sequenced_txn(txn_id.epoch, txn_id.position), txn_id);
    pending.commit_state = CommitState::AwaitingRedoResolve;
    scheduler.pending.insert(txn_id, pending);
    (scheduler, dir, data_side)
}

/// A resolve answer whose redo record carries no ops.
fn resolved_answer() -> Response {
    let resolved = nodedb_physical::physical_plan::CalvinResolvedPart {
        part: nodedb_physical::physical_plan::ResolvedTxnPart {
            index: 0,
            bytes: Vec::new(),
            done: true,
            opened: Some(nodedb_physical::physical_plan::ResolvedTxnOpen {
                len: 0,
                op_count: 0,
                ts_rejected: Vec::new(),
            }),
        },
        reply: Some(nodedb_physical::physical_plan::CalvinReplySpec::Count(
            Vec::new(),
        )),
    };
    let mut response = staged_response(Status::Ok, None);
    response.payload =
        Payload::from_vec(zerompk::to_msgpack_vec(&resolved).expect("encode resolved"));
    response
}

/// Where `txn_id`'s redo entry landed, if it is in the log.
fn proposed_at(scheduler: &Scheduler, txn_id: TxnId) -> Option<(u64, u64)> {
    match scheduler.pending.get(&txn_id).map(|p| p.commit_state) {
        Some(CommitState::AwaitingRedoApply { proposed }) => proposed,
        other => panic!("the txn awaits its redo apply, found {other:?}"),
    }
}

/// The committed entry of `group_id` at `index`. Ticks the single-voter
/// group until the entry commits.
fn committed_entry(scheduler: &Scheduler, group_id: u64, index: u64) -> Vec<u8> {
    let mut mr = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    for _ in 0..20 {
        let entries = mr
            .read_committed_entries(group_id, index, index)
            .expect("read the group's log");
        if let Some(entry) = entries.into_iter().find(|entry| entry.index == index) {
            return entry.data;
        }
        mr.wait_all_durable_blocking().expect("durable");
        mr.tick().expect("tick");
    }
    panic!("the entry at {index} never committed");
}

/// A committed write slice's resolve proposes exactly one entry: the
/// stamped redo of the slice, on the vShard's data group.
#[tokio::test]
async fn a_committed_write_slice_proposes_one_stamped_entry() {
    let txn_id = TxnId::new(14, 2);
    let (mut scheduler, _dir, _data_side) = resolving_leader(txn_id);
    let group_id = {
        let mr = scheduler
            .multi_raft
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mr.routing()
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .group_for_vshard(VSHARD)
            .expect("the fixture routes every vShard")
    };
    let last_before = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .last_log_index(group_id)
        .expect("the group is mounted");

    scheduler.finish_redo_resolve(txn_id, resolved_answer());

    let (proposed_group, index) = proposed_at(&scheduler, txn_id).expect("the redo is in the log");
    assert_eq!(proposed_group, group_id);
    assert_eq!(index, last_before + 1, "one entry, no chunks");
    let entry = ReplicatedEntry::from_bytes(&committed_entry(&scheduler, group_id, index))
        .expect("a replicated entry");
    assert_eq!(entry.vshard_id, VSHARD);
    assert!(
        matches!(
            entry.write,
            ReplicatedWrite::TransactionRedo {
                calvin: Some(_),
                ..
            }
        ),
        "the entry is the slice's stamped redo"
    );
    assert!(!scheduler.applied.is_applied(14, 2));
    assert!(!scheduler.is_apply_halted());
}

/// The group applied past the proposed entry with no install: a new
/// term overwrote it. The stall tick proposes the redo again.
#[tokio::test]
async fn an_overwritten_proposal_is_proposed_again() {
    let txn_id = TxnId::new(14, 2);
    let (mut scheduler, _dir, _data_side) = resolving_leader(txn_id);
    scheduler.finish_redo_resolve(txn_id, resolved_answer());
    let (group_id, first) = proposed_at(&scheduler, txn_id).expect("proposed");

    scheduler.retry_redo_proposals();
    assert_eq!(
        proposed_at(&scheduler, txn_id),
        Some((group_id, first)),
        "an entry the group has not applied past stays"
    );

    scheduler.shared.applied_index_watcher(group_id).bump(first);
    scheduler.retry_redo_proposals();

    let (_, second) = proposed_at(&scheduler, txn_id).expect("proposed again");
    assert!(second > first, "a new entry carries the redo");
    if let Some(pending) = scheduler.pending.get(&txn_id) {
        assert_eq!(
            pending.redo.as_ref().map(|owed| owed.attempts),
            Some(2),
            "each proposal names its own attempt"
        );
    }
}

/// A slice sequenced after an ordered cut's marker proposes nothing until
/// this node applied the cut's barrier in the vShard's group. Then the
/// pass that ends the hold proposes it.
#[tokio::test]
async fn a_slice_after_a_cut_marker_waits_for_the_barrier() {
    use crate::control::backup::cut_order::OrderedCut;
    use nodedb_cluster::calvin::types::SchedulerInput;

    let txn_id = TxnId::new(14, 2);
    let (mut scheduler, _dir, _data_side) = resolving_leader(txn_id);
    let cut = OrderedCut {
        hlc: scheduler.shared.hlc_clock.now().wall_ns,
        restore_point: 0,
        capture: None,
        mirror: None,
    };
    scheduler.process_scheduler_input(SchedulerInput::CutMarker {
        hlc: cut.hlc,
        restore_point: 0,
        barrier: Some(std::sync::Arc::new(cut.to_wire())),
    });

    scheduler.finish_redo_resolve(txn_id, resolved_answer());
    assert_eq!(proposed_at(&scheduler, txn_id), None, "the redo is held");
    scheduler.retry_redo_proposals();
    assert_eq!(
        proposed_at(&scheduler, txn_id),
        None,
        "the stall tick keeps it held"
    );

    let group_id = {
        let mr = scheduler
            .multi_raft
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mr.routing()
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .group_for_vshard(VSHARD)
            .expect("the fixture routes every vShard")
    };
    scheduler
        .shared
        .calvin
        .cut_barriers
        .note_applied(&cut, group_id, 1);
    assert!(scheduler.release_cut_holds());
    scheduler.retry_redo_proposals();
    assert!(
        proposed_at(&scheduler, txn_id).is_some(),
        "the barrier applied, so the redo is proposed"
    );
    assert!(!scheduler.is_apply_halted());
}

/// A proposal refused because this node no longer leads demotes the
/// scheduler: the txn is held `Following` for the next leader.
#[tokio::test]
async fn not_leader_demotes() {
    let txn_id = TxnId::new(14, 2);
    let (mut scheduler, _dir, _data_side) = resolving_leader(txn_id);
    step_down_from_data_group(&scheduler);

    scheduler.finish_redo_resolve(txn_id, resolved_answer());

    assert!(!scheduler.role.is_leader());
    assert_eq!(
        scheduler.pending.get(&txn_id).map(|p| p.commit_state),
        Some(CommitState::Following)
    );
    assert!(!scheduler.is_apply_halted());
    assert!(!scheduler.applied.is_applied(14, 2));
}

/// Part `index` of a streamed resolve answer over `parts`.
fn part_answer(parts: &[Vec<u8>], index: usize, len: u64, op_count: u64) -> Response {
    let resolved = nodedb_physical::physical_plan::CalvinResolvedPart {
        part: nodedb_physical::physical_plan::ResolvedTxnPart {
            index: index as u32,
            bytes: parts[index].clone(),
            done: index + 1 == parts.len(),
            opened: (index == 0).then(|| nodedb_physical::physical_plan::ResolvedTxnOpen {
                len,
                op_count,
                ts_rejected: Vec::new(),
            }),
        },
        reply: (index == 0)
            .then(|| nodedb_physical::physical_plan::CalvinReplySpec::Count(Vec::new())),
    };
    let mut response = staged_response(Status::Ok, None);
    response.payload =
        Payload::from_vec(zerompk::to_msgpack_vec(&resolved).expect("encode resolved"));
    response
}

/// A slice redo past the entry limit, resolved in several parts, travels
/// as chunk entries proposed as each part arrives, then one stamped final
/// entry. Between parts the slice awaits its next part. The chunks join
/// to the slice's whole framed content.
#[tokio::test]
async fn a_streamed_slice_redo_proposes_its_chunks_as_its_parts_arrive() {
    let txn_id = TxnId::new(14, 2);
    let (mut scheduler, _dir, _data_side) = resolving_leader(txn_id);
    let max_entry_bytes = scheduler.shared.redo_chunks.limits().max_entry_bytes;
    let ops: Vec<crate::wal::RedoSubRecord> = (0..5u8)
        .map(|byte| crate::wal::RedoSubRecord {
            record_type: nodedb_wal::record::RecordType::Put as u32,
            payload: vec![byte; max_entry_bytes / 2],
        })
        .collect();
    let framed = crate::wal::redo::frame::frame_resolved_lists(
        Vec::new(),
        ops.clone(),
        Vec::new(),
        max_entry_bytes,
    )
    .expect("frame the parts");
    let parts: Vec<Vec<u8>> = framed.parts.into_iter().collect();
    assert!(parts.len() > 2, "{} parts", parts.len());
    let group_id = {
        let mr = scheduler
            .multi_raft
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        mr.routing()
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .group_for_vshard(VSHARD)
            .expect("the fixture routes every vShard")
    };
    let last_before = scheduler
        .multi_raft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .last_log_index(group_id)
        .expect("the group is mounted");

    for index in 0..parts.len() {
        scheduler.finish_redo_resolve(
            txn_id,
            part_answer(&parts, index, framed.len, ops.len() as u64),
        );
        assert!(!scheduler.is_apply_halted(), "part {index}");
        if index + 1 < parts.len() {
            assert_eq!(
                scheduler.pending.get(&txn_id).map(|p| p.commit_state),
                Some(CommitState::AwaitingRedoResolve),
                "the slice asks for part {}",
                index + 1
            );
        }
    }
    let (_, last) = proposed_at(&scheduler, txn_id).expect("the final entry is in the log");
    let mut joined = Vec::new();
    let mut chunks = 0u32;
    for index in last_before + 1..last {
        let entry = ReplicatedEntry::from_bytes(&committed_entry(&scheduler, group_id, index))
            .expect("a replicated entry");
        match entry.write {
            ReplicatedWrite::RedoChunk {
                index: at, bytes, ..
            } => {
                assert_eq!(at, chunks, "chunks enter the log in order");
                assert!(bytes.len() <= max_entry_bytes);
                joined.extend_from_slice(&bytes);
                chunks += 1;
            }
            other => panic!("entry {index} is no chunk: {other:?}"),
        }
    }
    let last_entry = ReplicatedEntry::from_bytes(&committed_entry(&scheduler, group_id, last))
        .expect("the final entry");
    assert!(
        matches!(
            last_entry.write,
            ReplicatedWrite::TransactionRedo {
                body: crate::control::wal_replication::types::RedoBody::Chunked { count, .. },
                calvin: Some(_),
                ..
            } if count == chunks
        ),
        "the final entry names its {chunks} chunks"
    );
    let content = crate::control::wal_replication::types::RedoContent::from_framed(&joined)
        .expect("the chunks join to framed content");
    assert_eq!(content.redo.ops, ops);
    assert!(
        content.redo.calvin_stamp.is_some(),
        "the header carries the stamp"
    );
}
