use nodedb_cluster::{GroupAppliedWatchers, GroupApplyGates};
use nodedb_raft::message::LogEntry;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::distributed_applier::proposal_ledger::PROPOSAL_LEDGER_CAPACITY;
use crate::control::distributed_applier::propose_tracker::ProposeTracker;
use crate::wal::WalManager;

use super::super::context::FinishedApply;
use super::super::proposal_gate::PrefixStep;

const GROUP: u64 = 4;

fn slot(log_index: u64, state: SlotState) -> Slot {
    Slot {
        log_index,
        proposal_key: 0,
        collection: None,
        write_mark: None,
        user_write: false,
        state,
    }
}

/// Entry 5 holds its group with entry 6 queued behind it. Entry 6 never
/// starts and the applied index stays at 4 until an install covers 6.
/// Then 5 and 6 conclude covered and the applied index moves to 6.
#[tokio::test]
async fn a_held_entry_stops_its_group_until_an_install_covers_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(GROUP);
    assert!(state.raft_apply_gates.set(Arc::clone(&gates)).is_ok());
    let watchers = Arc::new(GroupAppliedWatchers::new());
    let tracker = Arc::new(ProposeTracker::new().with_group_watchers(Arc::clone(&watchers)));
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let mut pipeline = Pipeline::new(ctx, ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));

    let mut lane = Lane::new(GROUP);
    lane.push(slot(4, SlotState::Concluded(PrefixStep::Record(true))));
    lane.push(slot(5, SlotState::Held));
    lane.backlog.push_back(QueuedEntry::new(LogEntry {
        term: 1,
        index: 6,
        data: Vec::new(),
    }));
    pipeline.lanes.insert(GROUP, lane);

    pipeline.pump();
    pipeline.settle().await;
    assert_eq!(
        pipeline.lanes[&GROUP].backlog.len(),
        1,
        "entry 6 waits behind the held entry"
    );
    assert!(
        tracker.started_through(GROUP) < 6,
        "entry 6 never starts while entry 5 holds"
    );
    assert_eq!(watchers.get_or_create(GROUP).current(), 4);
    assert!(pipeline.awaits_install());
    assert!(
        state.redo_chunks.owes_snapshot(GROUP),
        "a held group owes a snapshot install"
    );
    assert!(!pipeline.retries_debt(), "the debt persisted");

    // A snapshot through entry 4 installs: entry 5 still holds.
    gates.install(GROUP).await.adopted(4);
    pipeline.pump();
    pipeline.settle().await;
    assert!(pipeline.lanes[&GROUP].is_held());
    assert_eq!(watchers.get_or_create(GROUP).current(), 4);

    // A snapshot through entry 6 installs.
    gates.install(GROUP).await.adopted(6);
    pipeline.pump();
    pipeline.settle().await;
    let lane = &pipeline.lanes[&GROUP];
    assert!(!lane.is_held());
    assert!(lane.backlog.is_empty());
    assert_eq!(tracker.started_through(GROUP), 6);
    assert_eq!(
        watchers.get_or_create(GROUP).current(),
        6,
        "entries 5 and 6 settle once the install covers them"
    );
    assert!(!pipeline.awaits_install());
}

/// The apply of a running entry that never returns a result.
fn exploding_apply() -> FinishedApply {
    panic!("the apply of entry 5 exploded")
}

/// Entry 5's apply panics with entry 6 queued behind it. Its waiter
/// receives an error at once, entry 5 holds the group, entry 6 never
/// starts, and the applied index stays at 4.
#[tokio::test]
async fn a_panicking_apply_answers_its_waiter_and_holds_its_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(GROUP);
    assert!(state.raft_apply_gates.set(Arc::clone(&gates)).is_ok());
    let watchers = Arc::new(GroupAppliedWatchers::new());
    let tracker = Arc::new(ProposeTracker::new().with_group_watchers(Arc::clone(&watchers)));
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let mut pipeline = Pipeline::new(ctx, ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));

    const KEY: u64 = 77;
    let waiter = tracker.register(GROUP, 5, KEY);
    let mut lane = Lane::new(GROUP);
    lane.push(slot(4, SlotState::Concluded(PrefixStep::Record(true))));
    lane.push(Slot {
        proposal_key: KEY,
        ..slot(5, SlotState::Running)
    });
    lane.backlog.push_back(QueuedEntry::new(LogEntry {
        term: 1,
        index: 6,
        data: Vec::new(),
    }));
    pipeline.lanes.insert(GROUP, lane);
    pipeline.running.push(finished_event(
        GROUP,
        5,
        Box::pin(async { exploding_apply() }),
    ));

    let event = pipeline.next_event().await.expect("the apply concludes");
    assert!(matches!(event, LoopEvent::Panicked { log_index: 5, .. }));
    pipeline.handle(event);
    pipeline.pump();
    pipeline.settle().await;

    let answered = waiter.await.expect("the waiter is answered");
    assert!(answered.is_err(), "a panicked apply answers with an error");
    let lane = &pipeline.lanes[&GROUP];
    assert_eq!(lane.held_index(), Some(5), "entry 5 holds its group");
    assert_eq!(lane.backlog.len(), 1, "entry 6 waits behind entry 5");
    assert_eq!(watchers.get_or_create(GROUP).current(), 4);
    assert!(pipeline.awaits_install());
    assert!(
        state.redo_chunks.owes_snapshot(GROUP),
        "a group held by a panic owes a snapshot install"
    );
}

/// A held group's debt write fails twice and files one report. The
/// loop's Raft-tick wake writes it again, with no batch or install, and
/// the debt persists.
///
/// The recorder is process-wide: nextest runs this test in its own
/// process.
#[tokio::test(start_paused = true)]
async fn a_failed_debt_write_persists_on_a_later_tick() {
    let reports = tempfile::tempdir().expect("reports dir");
    assert!(
        faultbox::init(
            faultbox::Config::new("nodedb-test", "0.0.0", reports.path()).install_panic_hook(false),
        ),
        "this test must be the first initializer of the recorder"
    );
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let gates = Arc::new(GroupApplyGates::new());
    gates.mount(GROUP);
    assert!(state.raft_apply_gates.set(Arc::clone(&gates)).is_ok());
    let watchers = Arc::new(GroupAppliedWatchers::new());
    let tracker = Arc::new(ProposeTracker::new().with_group_watchers(watchers));
    let ctx = ApplyContext {
        state: &state,
        tracker: &tracker,
    };
    let mut pipeline = Pipeline::new(ctx, ProposalLedger::new(PROPOSAL_LEDGER_CAPACITY));
    let mut lane = Lane::new(GROUP);
    lane.push(slot(4, SlotState::Concluded(PrefixStep::Record(true))));
    lane.push(slot(5, SlotState::Held));
    pipeline.lanes.insert(GROUP, lane);
    let catalog = state.credentials.catalog();

    catalog.fail_next_redo_snapshot_owed_write_for_test();
    pipeline.pump();
    assert!(pipeline.retries_debt());
    catalog.fail_next_redo_snapshot_owed_write_for_test();
    pipeline.pump();
    assert!(pipeline.retries_debt(), "the second write failed too");
    assert!(!state.redo_chunks.owes_snapshot(GROUP));

    // The sender stays open: only the timed wake can pump.
    let (_tx, mut rx) = tokio::sync::mpsc::channel::<ApplyBatch>(1);
    let ran = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        super::super::driver::drive(&mut pipeline, &mut rx, &state),
    )
    .await;
    assert!(ran.is_err(), "the loop waits for the held entry's install");
    assert!(!pipeline.retries_debt(), "a tick wrote the debt");
    assert!(state.redo_chunks.owes_snapshot(GROUP));
    assert!(pipeline.lanes[&GROUP].is_held());

    let debt_reports: u64 = faultbox::reader::list(reports.path())
        .expect("list reports")
        .iter()
        .filter(|group| {
            group.first.domain_kind.as_deref() == Some("nodedb.held_entry_debt_not_recorded")
        })
        .map(faultbox::reader::Group::occurrences)
        .sum();
    assert_eq!(debt_reports, 1, "one report for the failure run");
}
