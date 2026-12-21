use std::sync::Arc;

use nodedb_types::RowIdentity;

use super::*;
use crate::control::change_stream::journal::ChangeJournal;
use crate::control::change_stream::{ChangeEvent, ChangeOperation};
use crate::types::{DatabaseId, Lsn, TenantId};

const GROUP: ChangePartition = ChangePartition(3);

fn event(index: u64, tenant: u64) -> ChangeEvent {
    ChangeEvent {
        lsn: Lsn::new(index),
        tenant_id: TenantId::new(tenant),
        collection: "orders".into(),
        document_id: RowIdentity::from_user_key(format!("row-{index}")),
        operation: ChangeOperation::Insert,
        timestamp_ms: 1,
        after: None,
    }
}

/// Every run the leader reads from `after` on, until it holds nothing
/// more.
fn read_all(leader: &ChangeStream, mut after: CdcOffset, limit: usize) -> Vec<AppendedRun> {
    let mut runs = Vec::new();
    while let Some(run) = leader.forward_run(GROUP, after, limit).expect("read") {
        after = run.through;
        runs.push(run);
    }
    runs
}

/// The read crosses the journal, the pending events, and the ring, for
/// every tenant, in position order, each event once. Each run holds at
/// most `limit` events, and the runs chain with no gap.
#[test]
fn a_read_crosses_the_journal_pending_and_ring_unscoped() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = ChangeStream::new(4);
    let journal = Arc::new(ChangeJournal::open(dir.path(), 1 << 10).expect("open"));
    leader.attach_journal(journal).expect("attach");
    for index in 1..=12 {
        leader.settle_entry(3, index, DatabaseId::DEFAULT, vec![event(index, index % 3)]);
        if index == 6 {
            leader.journal_group(3, 6).expect("journal the first half");
        }
    }
    let runs = read_all(&leader, CdcOffset::ZERO, 5);
    let mut after = CdcOffset::whole_index(0);
    let mut positions = Vec::new();
    for run in &runs {
        assert!(run.events.len() <= 5, "a run stays bounded");
        assert_eq!(run.after.max(after), after, "the runs chain with no gap");
        after = run.through;
        positions.extend(run.events.iter().map(SequencedChangeEvent::position));
    }
    let expected: Vec<CdcOffset> = (1..=12)
        .map(|index| CdcOffset::data_event(0, index, 1))
        .collect();
    assert_eq!(positions, expected);
    assert_eq!(
        after,
        CdcOffset::whole_index(12),
        "the read reaches the frontier"
    );
    assert!(leader.forward_run(GROUP, after, 5).expect("read").is_none());
}

/// A stretch with no event is one empty run up to the frontier. A
/// position below the floor reads from the floor: a hole.
#[test]
fn idle_stretches_and_expired_positions() {
    let leader = ChangeStream::new(8);
    leader.settle_entry(3, 1, DatabaseId::DEFAULT, vec![event(1, 1)]);
    for index in 2..=4 {
        leader.settle_group(3, index, index);
    }
    let idle = leader
        .forward_run(GROUP, CdcOffset::whole_index(1), 8)
        .expect("read")
        .expect("the frontier moved");
    assert!(idle.events.is_empty());
    assert_eq!(idle.after, CdcOffset::whole_index(1));
    assert_eq!(idle.through, CdcOffset::whole_index(4));

    leader.install_group_floor(3, 6);
    leader.settle_entry(3, 7, DatabaseId::DEFAULT, vec![event(7, 1)]);
    let holed = leader
        .forward_run(GROUP, CdcOffset::whole_index(4), 8)
        .expect("read")
        .expect("a run past the floor");
    assert_eq!(
        holed.after,
        CdcOffset::whole_index(6),
        "the hole starts at the floor"
    );
    assert_eq!(holed.events.len(), 1);
}
