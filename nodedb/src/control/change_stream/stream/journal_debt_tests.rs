use super::*;

fn refused() -> crate::Error {
    crate::Error::Internal {
        detail: "disk refused the write".into(),
    }
}

/// A group halts after [`HALT_FAILURES`] failed writes in a row, or
/// once [`HALT_EVENTS`] events wait. The write that succeeds pays the
/// debt and hands its halt back for the wedge to clear.
#[test]
fn a_group_halts_while_its_writes_keep_failing_and_resumes_once_paid() {
    let mut debt = JournalDebt::default();
    for _ in 1..HALT_FAILURES {
        debt.failed(4, &refused());
    }
    assert!(debt.owes() && debt.owed.contains_key(&4) && !debt.owed.contains_key(&5));
    assert!(debt.halt(4, 10, None).is_none(), "below both bounds");
    assert!(
        debt.halt(4, HALT_EVENTS, Some(CdcOffset::data_event(0, 9, 1)))
            .is_some_and(|report| report.raft_index == 9),
        "the waiting events alone halt it"
    );
    debt.failed(4, &refused());
    let report = debt.halt(4, 0, None).expect("still halted");
    assert!(report.error.contains("disk refused the write"));

    debt.paid(4);
    assert!(!debt.owes());
    assert_eq!(debt.cleared, vec![report]);
    assert!(
        debt.halt(4, HALT_EVENTS, None).is_none(),
        "a paid group runs"
    );
}

/// One failed write with [`HALT_EVENTS`] settled events waiting halts
/// the group and marks the node not ready. The write that succeeds
/// journals them, and the next clear lifts the halt from the wedge.
#[test]
fn waiting_events_alone_halt_a_group_until_the_journal_takes_them() {
    use std::sync::Arc;

    use crate::control::change_stream::journal::ChangeJournal;
    use crate::control::change_stream::{ChangeEvent, ChangeOperation};
    use crate::types::{DatabaseId, Lsn, TenantId};

    const GROUP: u64 = 4;
    let dir = tempfile::tempdir().expect("tempdir");
    let stream = ChangeStream::new(8);
    let journal = Arc::new(ChangeJournal::open(dir.path(), HALT_EVENTS).expect("open"));
    stream.attach_journal(Arc::clone(&journal)).expect("attach");
    let wedge = MetadataApplyWedge::default();
    let events = (0..HALT_EVENTS)
        .map(|row| ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: nodedb_types::RowIdentity::from_user_key(format!("e{row}")),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        })
        .collect();
    stream.stage(GROUP, 3, DatabaseId::DEFAULT, events);
    stream.settle_group(GROUP, 3, 3);

    journal.fail_next_persists_for_test(1);
    assert!(stream.journal_group(GROUP, 3).is_err());
    assert_eq!(stream.held_events(), HALT_EVENTS, "no event is dropped");
    assert!(
        stream.journal_halts(GROUP, &wedge),
        "one failure with the bound reached halts the group"
    );
    let report = wedge.report().expect("the node is not ready");
    assert_eq!(report.entry_kind, "change journal");
    assert_eq!(report.raft_index, 3, "the oldest waiting entry");

    stream.journal_group(GROUP, 3).expect("the write succeeds");
    assert_eq!(stream.held_events(), 0);
    assert!(!stream.journal_halts(GROUP, &wedge), "a paid group runs");
    assert!(wedge.is_wedged(), "the halt stays until the clear");
    stream.clear_journal_halts(&wedge);
    assert!(!wedge.is_wedged(), "the clear lifts the halt");
}
