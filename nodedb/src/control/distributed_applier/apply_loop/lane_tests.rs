use super::super::proposal_gate::HoldReason;
use super::*;

fn settles(durable: bool) -> Settlement {
    Settlement::Settles(PrefixStep::Record(durable))
}

fn holds() -> Settlement {
    Settlement::Holds(HoldReason::BodyMissing)
}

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

#[test]
fn entries_settle_in_log_order_whatever_order_they_finish() {
    let tracker = ProposeTracker::new();
    let mut lane = Lane::new(1);
    lane.push(slot(5, SlotState::Running));
    lane.push(slot(6, SlotState::Running));
    lane.push(slot(7, SlotState::Running));

    assert!(lane.conclude(7, true, |_| settles(true)));
    assert!(lane.conclude(6, true, |_| settles(true)));
    assert!(
        !lane.conclude(6, true, |_| settles(true)),
        "6 concluded already"
    );
    assert_eq!(
        lane.settle(&tracker, &TenantMarks::default()),
        0,
        "entry 5 still runs"
    );
    assert_eq!(lane.take_floor_to_save(), None);
    assert_eq!(
        tracker.applying(1).map(|entry| entry.log_index),
        Some(5),
        "the timeout diagnostic names the entry the group waits behind"
    );

    assert!(lane.conclude(5, true, |_| settles(true)));
    assert_eq!(lane.settle(&tracker, &TenantMarks::default()), 3);
    assert_eq!(lane.take_floor_to_save(), Some(7));
    assert_eq!(lane.take_floor_to_save(), None, "a saved floor saves once");
    assert!(tracker.applying(1).is_none());
}

/// A held entry neither settles nor moves the applied index. Entries
/// before it settle.
#[test]
fn a_held_entry_neither_settles_nor_advances_the_applied_index() {
    let watchers = std::sync::Arc::new(nodedb_cluster::GroupAppliedWatchers::new());
    let tracker = ProposeTracker::new().with_group_watchers(std::sync::Arc::clone(&watchers));
    let marks = TenantMarks::default();
    let mut lane = Lane::new(1);
    lane.push(slot(1, SlotState::Running));
    lane.push(slot(2, SlotState::Running));
    assert!(lane.conclude(2, false, |_| holds()));
    assert_eq!(lane.held_index(), Some(2));
    assert!(lane.has_running(), "entry 1 still runs");

    assert!(lane.conclude(1, true, |_| settles(true)));
    assert_eq!(lane.settle(&tracker, &marks), 1);
    assert_eq!(watchers.get_or_create(1).current(), 1);
    assert_eq!(lane.take_floor_to_save(), Some(1));

    assert_eq!(lane.settle(&tracker, &marks), 0, "entry 2 holds the lane");
    assert_eq!(
        watchers.get_or_create(1).current(),
        1,
        "the applied index stays below the held entry"
    );
    assert_eq!(
        tracker.applying(1).map(|entry| entry.log_index),
        Some(2),
        "the group waits behind the held entry"
    );
    assert_eq!(lane.take_floor_to_save(), None);
}

/// A snapshot that installs below the held entry leaves it held. One
/// that covers it concludes it, and the floor passes it.
#[test]
fn only_a_covering_snapshot_releases_a_held_entry() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(1);
    lane.push(slot(1, SlotState::Concluded(PrefixStep::Record(true))));
    let mut held = slot(2, SlotState::Running);
    held.proposal_key = 77;
    lane.push(held);
    assert!(lane.conclude(2, false, |_| holds()));
    lane.settle(&tracker, &marks);
    assert_eq!(lane.take_floor_to_save(), Some(1));

    assert_eq!(
        lane.cover_through(1),
        Vec::<u64>::new(),
        "the install is below entry 2"
    );
    assert!(lane.is_held());
    assert_eq!(lane.settle(&tracker, &marks), 0);

    assert_eq!(lane.cover_through(4), vec![77]);
    assert!(!lane.is_held());
    assert_eq!(lane.settle(&tracker, &marks), 1);
    assert_eq!(lane.last_settled(), Some(2));
    assert_eq!(lane.take_floor_to_save(), Some(4));
}

/// A transient failure breaks the floor and the lane moves on. A later
/// entry still settles, and the floor holds below the break.
#[test]
fn a_non_durable_entry_holds_the_floor_but_not_the_lane() {
    let tracker = ProposeTracker::new();
    let mut lane = Lane::new(1);
    lane.push(slot(1, SlotState::Concluded(PrefixStep::Record(true))));
    lane.push(slot(2, SlotState::Concluded(PrefixStep::Record(false))));
    assert_eq!(lane.settle(&tracker, &TenantMarks::default()), 2);
    assert_eq!(lane.take_floor_to_save(), Some(1));

    lane.push(slot(3, SlotState::Concluded(PrefixStep::Record(true))));
    assert_eq!(lane.settle(&tracker, &TenantMarks::default()), 1);
    assert!(!lane.is_held());
    assert_eq!(
        lane.take_floor_to_save(),
        None,
        "a floor past entry 2 would let the next boot skip it"
    );
}

#[test]
fn a_covering_snapshot_lets_the_floor_pass_a_broken_entry() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(1);
    lane.push(slot(1, SlotState::Concluded(PrefixStep::Record(true))));
    lane.push(slot(2, SlotState::Concluded(PrefixStep::Record(false))));
    lane.push(slot(3, SlotState::Running));
    lane.settle(&tracker, &marks);
    assert_eq!(lane.take_floor_to_save(), Some(1));

    // A snapshot at index 4 installs while entry 3 still runs.
    assert_eq!(lane.cover_through(4), Vec::<u64>::new());
    assert_eq!(lane.take_floor_to_save(), Some(4));

    assert!(lane.conclude(3, false, |_| settles(false)));
    lane.push(slot(5, SlotState::Concluded(PrefixStep::Record(true))));
    lane.settle(&tracker, &marks);
    assert_eq!(
        lane.take_floor_to_save(),
        Some(5),
        "the snapshot holds entries 2 and 3"
    );
}

#[test]
fn a_broken_entry_above_the_snapshot_still_holds_the_floor() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(1);
    assert_eq!(lane.cover_through(4), Vec::<u64>::new());
    lane.push(slot(5, SlotState::Concluded(PrefixStep::Record(false))));
    lane.push(slot(6, SlotState::Concluded(PrefixStep::Record(true))));
    lane.settle(&tracker, &marks);
    assert_eq!(lane.take_floor_to_save(), Some(4));
    assert_eq!(
        lane.take_floor_to_save(),
        None,
        "a floor past entry 5 would let the next boot skip it"
    );
}

#[test]
fn an_enqueue_that_returns_unblocks_the_next_start() {
    let tracker = ProposeTracker::new();
    let mut lane = Lane::new(2);
    lane.push(slot(4, SlotState::Starting));
    lane.blocking = Some(4);
    assert!(lane.has_running());

    assert!(lane.enqueued(4, SlotState::Running, Some("docs".to_owned()), true));
    assert_eq!(lane.blocking, None);
    lane.settle(&tracker, &TenantMarks::default());
    assert_eq!(
        tracker.applying(2).and_then(|entry| entry.collection),
        Some("docs".to_owned())
    );
    assert!(
        !lane.enqueued(4, SlotState::Running, None, false),
        "4 left its enqueue"
    );
}

#[test]
fn a_user_write_raises_its_mark_before_the_applied_index_moves() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(4);
    let mut write = slot(1, SlotState::Concluded(PrefixStep::Record(true)));
    write.write_mark = Some((7, 500, 0));
    write.user_write = true;
    write.collection = Some("docs".to_owned());
    let mut index_change = slot(2, SlotState::Concluded(PrefixStep::Record(true)));
    index_change.write_mark = Some((7, 900, 0));
    lane.push(write);
    lane.push(index_change);

    lane.settle(&tracker, &marks);
    let mark = marks.get(4, 7).expect("the write's mark");
    assert_eq!(
        mark.hlc, 500,
        "an entry that writes no user data raises no mark"
    );
    assert_eq!(mark.collection.as_deref(), Some("docs"));
}

#[test]
fn a_restore_write_raises_the_restore_mark_under_its_id() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(4);
    let mut write = slot(1, SlotState::Concluded(PrefixStep::Record(true)));
    write.write_mark = Some((7, 600, 42));
    write.user_write = true;
    lane.push(write);

    lane.settle(&tracker, &marks);
    assert_eq!(marks.get(4, 7), None, "a restore write raises no user mark");
    let all = marks.get_all(4, 7);
    assert_eq!(all.len(), 1);
    assert_eq!((all[0].hlc, all[0].restore_id), (600, 42));
}

#[test]
fn a_refused_user_write_raises_no_mark() {
    let tracker = ProposeTracker::new();
    let marks = TenantMarks::default();
    let mut lane = Lane::new(4);
    let mut refused = slot(1, SlotState::Running);
    refused.write_mark = Some((7, 500, 0));
    refused.user_write = true;
    refused.collection = Some("docs".to_owned());
    lane.push(refused);

    assert!(lane.conclude(1, false, |_| settles(true)));
    lane.settle(&tracker, &marks);
    assert_eq!(
        marks.get(4, 7),
        None,
        "a write that changed no row must not refuse a restore"
    );
}

#[test]
fn a_barrier_completes_only_after_every_earlier_entry() {
    let tracker = ProposeTracker::new();
    let mut lane = Lane::new(3);
    lane.push(slot(1, SlotState::Running));
    lane.push(slot(2, SlotState::Barrier));
    let mut barrier = tracker.register(3, 2, 0);

    lane.settle(&tracker, &TenantMarks::default());
    assert!(barrier.try_recv().is_err(), "entry 1 still runs");

    assert!(lane.conclude(1, true, |_| settles(true)));
    lane.settle(&tracker, &TenantMarks::default());
    assert!(matches!(barrier.try_recv(), Ok(Ok(_))));
}

/// The stamped redo entry of a Calvin slice that raises the write mark
/// when `user_write` holds, proposed with commit HLC 77.
fn calvin_redo_entry(user_write: bool) -> QueuedEntry {
    let payload = crate::control::wal_replication::transaction_redo::TransactionRedoPayload {
        redo: crate::wal::RedoRecord {
            version: 1,
            ops: Vec::new(),
            calvin_stamp: None,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: Default::default(),
        },
        collections: vec!["orders".into()],
        incarnation_names: Vec::new(),
        sum_targets: Vec::new(),
        identities: Vec::new(),
        event_source: crate::event::EventSource::User,
        origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
        calvin: Some(CalvinRedoMeta {
            epoch_system_ms: 0,
            reply: nodedb_physical::physical_plan::CalvinReplySpec::Count(Vec::new()),
            primary_write: true,
            user_write,
            returning: false,
        }),
        reads: Vec::new(),
        snapshot_ordinal: None,
        adds_storage: false,
        pins: Default::default(),
    };
    let mut entry = crate::control::wal_replication::encode::transaction_redo_entry(
        crate::types::TenantId::new(4),
        crate::types::DatabaseId::DEFAULT,
        crate::types::VShardId::new(2),
        &payload,
    );
    entry.write_hlc = 77;
    QueuedEntry::new(LogEntry {
        term: 1,
        index: 9,
        data: entry.to_bytes(),
    })
}

/// A Calvin slice that writes only derived rows or schema raises no write
/// mark, even as the slice that deposits the reply. A slice that changes
/// a tenant row raises its commit HLC.
#[test]
fn only_a_calvin_slice_that_changes_a_row_carries_a_write_stamp() {
    assert_eq!(calvin_redo_entry(true).write_stamp(), Some((4, 77, 0)));
    assert_eq!(calvin_redo_entry(false).write_stamp(), None);
    assert!(calvin_redo_entry(true).plan_writes_user_data());
    assert!(!calvin_redo_entry(false).plan_writes_user_data());
}

/// Two entries that ran together can both hold. A snapshot between them
/// releases the first one only.
#[test]
fn a_snapshot_below_a_second_held_entry_leaves_the_lane_held() {
    let mut lane = Lane::new(1);
    let held = |log_index| Slot {
        proposal_key: log_index * 10,
        ..slot(log_index, SlotState::Running)
    };
    lane.push(held(5));
    lane.push(held(6));
    assert!(lane.conclude(5, true, |_| holds()));
    assert!(lane.conclude(6, true, |_| holds()));
    assert_eq!(lane.held_index(), Some(5));

    assert_eq!(lane.cover_through(5), [50]);
    assert_eq!(lane.held_index(), Some(6));
    assert_eq!(lane.cover_through(6), [60]);
    assert!(!lane.is_held());
}
