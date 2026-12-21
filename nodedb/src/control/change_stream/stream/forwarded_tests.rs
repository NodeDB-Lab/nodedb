use std::sync::Arc;

use super::*;
use crate::control::change_stream::CursorStep;
use crate::control::change_stream::journal::ChangeJournal;
use crate::control::change_stream::stream::forward_read::FORWARD_RUN_EVENTS;

const GROUP: ChangePartition = ChangePartition(3);

fn event(index: u64, document: &str) -> ChangeEvent {
    ChangeEvent {
        lsn: Lsn::new(index),
        tenant_id: TenantId::new(1),
        collection: "orders".into(),
        document_id: RowIdentity::from_user_key(document),
        operation: ChangeOperation::Insert,
        timestamp_ms: 1,
        after: None,
    }
}

fn journaled(dir: &std::path::Path, capacity: usize) -> (ChangeStream, Arc<ChangeJournal>) {
    let stream = ChangeStream::new(capacity);
    let journal = Arc::new(ChangeJournal::open(dir, 1 << 16).expect("open journal"));
    stream.attach_journal(Arc::clone(&journal)).expect("attach");
    (stream, journal)
}

/// The leader's next run of [`GROUP`] past `after`, as the wire carries
/// it.
fn next_run(leader: &ChangeStream, after: CdcOffset) -> NotifyBroadcastMsg {
    let run = leader
        .forward_run(GROUP, after, FORWARD_RUN_EVENTS)
        .expect("read the leader")
        .expect("a run past the position");
    NotifyBroadcastMsg::from_run(1, &run)
}

fn journal_positions(journal: &ChangeJournal, upto: u64) -> Vec<CdcOffset> {
    journal
        .read(
            GROUP,
            CdcOffset::ZERO,
            CdcOffset::whole_index(upto),
            None,
            1 << 16,
        )
        .expect("read the journal")
        .changes
        .iter()
        .map(|change| change.position)
        .collect()
}

/// A run answers `Taken` only once the journal holds it. A failed write
/// answers `Refused`: the ring, the live feed, and the reported
/// position take nothing of the run. The run sent again answers
/// `Taken`, and the journal already holds its events as it answers.
#[test]
fn no_run_is_taken_before_the_journal_holds_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = ChangeStream::new(16);
    let (follower, journal) = journaled(dir.path(), 16);
    let mut live = follower.subscribe(None, Some(TenantId::new(1)));
    let wedge = MetadataApplyWedge::default();
    leader.settle_entry(3, 1, DatabaseId::DEFAULT, vec![event(1, "a")]);
    let run = next_run(&leader, CdcOffset::ZERO);

    let probe = follower.deliver_remote_notify(&NotifyBroadcastMsg::probe(1, GROUP), &wedge);
    assert_eq!(probe.answer, NotifyAnswer::Taken);
    assert_eq!(probe.through, None, "the follower never saw the group");

    journal.fail_next_persists_for_test(1);
    let refused = follower.deliver_remote_notify(&run, &wedge);
    assert!(matches!(refused.answer, NotifyAnswer::Refused { .. }));
    assert_eq!(refused.through, None, "the position did not move");
    assert!(live.try_recv_sequenced().is_err(), "the ring took nothing");
    assert_eq!(follower.events_published(), 0);
    assert!(journal_positions(&journal, 1).is_empty());

    let taken = follower.deliver_remote_notify(&run, &wedge);
    assert_eq!(taken.answer, NotifyAnswer::Taken);
    assert_eq!(taken.through, Some(CdcOffset::whole_index(1)));
    assert_eq!(
        journal_positions(&journal, 1),
        vec![CdcOffset::data_event(0, 1, 1)],
        "the journal holds the run it acked"
    );
    let delivered = live.try_recv_sequenced().expect("the taken run");
    assert_eq!(delivered.document_id.as_str(), "a");
}

/// A run that repeats a stretch the follower holds answers `Taken` and
/// publishes nothing, even while the journal refuses writes. A run that
/// starts above the follower's position records a hole, and every
/// cursor below it resets.
#[test]
fn forwarded_runs_deduplicate_and_report_a_hole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = ChangeStream::new(16);
    let (follower, journal) = journaled(dir.path(), 16);
    let mut live = follower.subscribe(None, Some(TenantId::new(1)));
    let mut cursor = live.start_cursor().clone();
    let wedge = MetadataApplyWedge::default();

    leader.settle_entry(3, 1, DatabaseId::DEFAULT, vec![event(1, "a")]);
    let first = next_run(&leader, CdcOffset::ZERO);
    let taken = follower.deliver_remote_notify(&first, &wedge);
    assert_eq!(taken.answer, NotifyAnswer::Taken);
    journal.fail_next_persists_for_test(1);
    let repeat = follower.deliver_remote_notify(&first, &wedge);
    assert_eq!(
        repeat.answer,
        NotifyAnswer::Taken,
        "a held run needs no write"
    );
    journal.fail_next_persists_for_test(0);
    let delivered = live.try_recv_sequenced().expect("the first run");
    assert_eq!(cursor.accept(&delivered), CursorStep::Deliver);
    assert!(
        live.try_recv_sequenced().is_err(),
        "the repeat appended nothing"
    );

    // The leader no longer holds entry 2 when it feeds the follower.
    leader.settle_entry(3, 2, DatabaseId::DEFAULT, vec![event(2, "lost")]);
    leader.install_group_floor(3, 2);
    leader.settle_entry(3, 3, DatabaseId::DEFAULT, vec![event(3, "c")]);
    let holed = next_run(&leader, CdcOffset::whole_index(1));
    assert_eq!(
        holed.after,
        CdcOffset::whole_index(2),
        "the run starts at the floor"
    );
    assert_eq!(
        follower.deliver_remote_notify(&holed, &wedge).answer,
        NotifyAnswer::Taken
    );
    let after_hole = live.try_recv_sequenced().expect("the run past the hole");
    assert_eq!(cursor.accept(&after_hole), CursorStep::Reset);
    assert_eq!(follower.events_published(), 2);
}
