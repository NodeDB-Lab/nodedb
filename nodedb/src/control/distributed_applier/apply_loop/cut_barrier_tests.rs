use std::sync::{Arc, Mutex};

use nodedb_raft::message::LogEntry;
use nodedb_types::MirrorCutMark;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::distributed_applier::applier::ApplyBatch;
use crate::control::distributed_applier::proposal_ledger::{
    PROPOSAL_LEDGER_CAPACITY, ProposalLedger,
};
use crate::control::distributed_applier::propose_tracker::ProposeTracker;
use crate::control::wal_replication::types::MirrorBarrier;
use crate::control::wal_replication::{RaftAppliedIndexSink, RaftCompactor};
use crate::wal::WalManager;

use super::super::pipeline::Pipeline;

const GROUP: u64 = 4;

/// With no write in the group, a mirror cut's barrier alone moves the
/// durable floor and fires the compaction trigger. A cut per second would
/// otherwise pile up behind a floor that never moves.
#[tokio::test]
async fn a_mirror_barrier_moves_the_durable_floor_and_runs_compaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let saved = Arc::new(Mutex::new(Vec::new()));
    let saved_by_sink = Arc::clone(&saved);
    let sink: Arc<RaftAppliedIndexSink> = Arc::new(move |group, index| {
        saved_by_sink.lock().expect("saved").push((group, index));
        Ok(())
    });
    assert!(state.raft_applied_index_sink.set(sink).is_ok());
    let compacted = Arc::new(Mutex::new(Vec::new()));
    let compacted_by_compactor = Arc::clone(&compacted);
    let compactor: Arc<RaftCompactor> = Arc::new(move |group, index| {
        compacted_by_compactor
            .lock()
            .expect("compacted")
            .push((group, index));
        Ok(false)
    });
    assert!(state.raft_compactor.set(compactor).is_ok());

    let barrier = ReplicatedEntry::new(
        0,
        0,
        2,
        ReplicatedWrite::CutBarrier {
            hlc: 5,
            restore_point: 0,
            capture: None,
            mirror: Some(MirrorBarrier {
                mark: MirrorCutMark {
                    seq: 7,
                    cap_ordinal: 6,
                    metadata_index: 0,
                    surrogate_hwm: 0,
                },
                calvin_floors: Vec::new(),
            }),
        },
    );
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let mut pipeline = Pipeline::new(ctx, ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    pipeline.accept(ApplyBatch {
        group_id: GROUP,
        entries: vec![LogEntry {
            term: 1,
            index: 1,
            data: barrier.encode().expect("encode"),
        }],
    });
    pipeline.pump();
    pipeline.settle().await;

    assert_eq!(*saved.lock().expect("saved"), vec![(GROUP, 1)]);
    assert_eq!(*compacted.lock().expect("compacted"), vec![(GROUP, 1)]);
}
