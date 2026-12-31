use super::*;
use crate::event::types::{EventSource, RecordPosition};
use crate::types::{DatabaseId, TenantId, VShardId};

fn event(lsn: u64, row: &str, op: WriteOp) -> WriteEvent {
    WriteEvent {
        sequence: 0,
        collection: Arc::from("orders"),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key(row)),
        lsn: Lsn::new(lsn),
        record: Some(RecordPosition::first(Lsn::new(lsn))),
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: None,
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn a_repeated_row_counts_up_and_a_new_record_starts_over() {
    let mut numbering = RecordNumbering::new();
    let mut events = vec![
        event(9, "a", WriteOp::Insert),
        event(9, "a", WriteOp::Update),
        event(9, "b", WriteOp::Insert),
        event(9, "a", WriteOp::Delete),
        event(10, "a", WriteOp::Insert),
    ];
    for event in &mut events {
        numbering.stamp(event);
    }
    let occurrences: Vec<u32> = events
        .iter()
        .map(|e| e.record.map(|r| r.occurrence).unwrap_or(u32::MAX))
        .collect();
    assert_eq!(occurrences, vec![0, 1, 0, 0, 0]);
}

/// A position whose events arrive in two runs, with another position's
/// events between them, keeps counting where its first run stopped.
#[test]
fn a_position_split_by_another_keeps_counting() {
    let mut numbering = RecordNumbering::new();
    let mut events = vec![
        event(9, "a", WriteOp::Insert),
        event(10, "a", WriteOp::Insert),
        event(9, "a", WriteOp::Update),
    ];
    for event in &mut events {
        numbering.stamp(event);
    }
    let occurrences: Vec<u32> = events
        .iter()
        .map(|e| e.record.map(|r| r.occurrence).unwrap_or(u32::MAX))
        .collect();
    assert_eq!(occurrences, vec![0, 0, 1]);
}
