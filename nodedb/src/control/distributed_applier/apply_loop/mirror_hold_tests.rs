use std::sync::Arc;

use nodedb_raft::message::LogEntry;
use nodedb_types::{MirrorCutAdvance, MirrorCutState, MirrorStatus};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::distributed_applier::applier::ApplyBatch;
use crate::control::distributed_applier::proposal_ledger::{
    PROPOSAL_LEDGER_CAPACITY, ProposalLedger,
};
use crate::control::distributed_applier::propose_tracker::ProposeTracker;
use crate::control::mirror::test_fixture::mirror_descriptor;
use crate::control::wal_replication::ReplicatedEntry;
use crate::wal::WalManager;

use super::super::pipeline::Pipeline;

const DB: DatabaseId = DatabaseId::new(1300);
const GROUP: u64 = 4;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    state.mirror.cuts.apply_descriptor(&mirror_descriptor(
        DB.as_u64(),
        "mirror_db",
        MirrorStatus::Following,
    ));
    (state, dir)
}

fn raise(state: &SharedState, cut: u64, epoch: u64) {
    let next = MirrorCutState::default()
        .advanced(&MirrorCutAdvance {
            cut,
            epoch,
            ..MirrorCutAdvance::default()
        })
        .expect("raises");
    state.mirror.cuts.apply_state(DB, &next);
}

fn seal(index: u64, cut: u64, epoch: u64, last: bool) -> LogEntry {
    let mut entry = ReplicatedEntry::new(
        1,
        DB.as_u64(),
        2,
        ReplicatedWrite::MirrorSeal {
            last,
            calvin_floors: vec![MirrorCalvinFloor {
                vshard: 2,
                epoch: 7,
            }],
        },
    );
    entry.mirror = Some(MirrorEntryStamp {
        source_group: 0,
        source_index: 0,
        cut,
        epoch,
    });
    LogEntry {
        term: 1,
        index,
        data: entry.encode().expect("encode"),
    }
}

fn queued(entry: LogEntry) -> QueuedEntry {
    QueuedEntry::new(entry)
}

#[test]
fn an_entry_with_no_stamp_never_holds() {
    let (state, _dir) = state();
    let entry = ReplicatedEntry::new(
        1,
        DB.as_u64(),
        2,
        ReplicatedWrite::MirrorSeal {
            last: false,
            calvin_floors: Vec::new(),
        },
    );
    let plain = queued(LogEntry {
        term: 1,
        index: 3,
        data: entry.encode().expect("encode"),
    });
    assert_eq!(mirror_turn(&state, &plain), MirrorTurn::Proceed);
    let noop = queued(LogEntry {
        term: 1,
        index: 3,
        data: Vec::new(),
    });
    assert_eq!(mirror_turn(&state, &noop), MirrorTurn::Proceed);
}

#[test]
fn an_entry_waits_for_its_cut_then_follows_its_epoch() {
    let (state, _dir) = state();
    let entry = queued(seal(3, 1, 5, false));
    assert_eq!(mirror_turn(&state, &entry), MirrorTurn::Wait);
    raise(&state, 1, 5);
    assert_eq!(mirror_turn(&state, &entry), MirrorTurn::Proceed);
    let stale = queued(seal(4, 1, 4, false));
    assert_eq!(mirror_turn(&state, &stale), MirrorTurn::Skip);
}

/// A new applier that resumes PROMOTE stamps its own epoch on the last
/// seal, so the last seal applies whatever the row says of the epoch.
#[test]
fn the_last_seal_applies_for_any_epoch() {
    let (state, _dir) = state();
    raise(&state, 1, 5);
    let last = queued(seal(3, 1, 9, true));
    assert_eq!(mirror_turn(&state, &last), MirrorTurn::Proceed);
}

/// An entry whose floor this node has not reached waits. Its mirror can be
/// one this node has not created yet.
#[test]
fn an_entry_waits_for_its_metadata_floor_before_any_verdict() {
    let (state, _dir) = state();
    let watcher = state.applied_index_watcher(METADATA_GROUP_ID);
    let floor = watcher.current() + 2;
    let mut entry = ReplicatedEntry::from_bytes(&seal(3, 1, 5, false).data).expect("decode");
    entry.metadata_floor = floor;
    entry.database_id = DB.as_u64() + 1;
    let held = queued(LogEntry {
        term: 1,
        index: 3,
        data: entry.encode().expect("encode"),
    });
    assert_eq!(mirror_turn(&state, &held), MirrorTurn::Wait);
    watcher.bump(floor);
    assert_eq!(
        mirror_turn(&state, &held),
        MirrorTurn::Skip,
        "past its floor, an unknown database is a dropped one"
    );
}

/// The whole lane: a held entry stops its group with no effect. The cut
/// releases it in order. A former applier's copy leaves no trace, and its
/// key stays free for the new epoch's copy.
#[tokio::test]
async fn a_held_entry_stops_its_group_until_its_cut_is_ready() {
    let (state, _dir) = state();
    let tracker = Arc::new(ProposeTracker::new());
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let mut pipeline = Pipeline::new(ctx, ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    let stale = seal(1, 1, 4, false);
    let stale_key = queued(stale.clone()).proposal_key();
    pipeline.accept(ApplyBatch {
        group_id: GROUP,
        entries: vec![stale, seal(2, 1, 5, false)],
    });

    pipeline.pump();
    pipeline.settle().await;
    assert!(pipeline.awaits_mirror());
    assert_eq!(tracker.started_through(GROUP), 0, "nothing starts");
    assert_eq!(state.mirror.cuts.sealed_cut(DB, GROUP), None);

    raise(&state, 1, 5);
    pipeline.pump();
    pipeline.settle().await;
    assert!(!pipeline.awaits_mirror());
    assert_eq!(tracker.started_through(GROUP), 2, "both entries start");
    assert_eq!(state.mirror.cuts.sealed_cut(DB, GROUP), Some(1));
    assert!(
        state
            .calvin
            .applied
            .get_or_create_mirror(DB.as_u64(), 2)
            .is_applied(7, 0),
        "the seal folds the source's fully applied epoch"
    );

    let carried = tracker.committed_keys_through(GROUP, 2);
    assert!(
        !carried.keys.iter().any(|(_, key)| *key == stale_key),
        "a snapshot carries no key of a skipped copy"
    );
}
