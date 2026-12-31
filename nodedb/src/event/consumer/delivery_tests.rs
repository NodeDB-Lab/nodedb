use super::*;
use crate::event::types::{EventSource, RecordPosition, WriteOp};
use crate::types::{DatabaseId, TenantId, VShardId};

fn event(record: Option<(u64, u32)>, row: &str, op: WriteOp) -> WriteEvent {
    WriteEvent {
        sequence: 0,
        collection: Arc::from("orders"),
        op,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key(row)),
        lsn: Lsn::new(record.map(|(lsn, _)| lsn).unwrap_or(1)),
        record: record.map(|(lsn, occurrence)| RecordPosition {
            lsn: Lsn::new(lsn),
            occurrence,
        }),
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
fn a_second_copy_of_an_event_is_refused() {
    let mut guard = DeliveryGuard::new(Lsn::new(5));
    assert!(guard.admit(&event(Some((6, 0)), "a", WriteOp::Insert)));
    // Catch-up rebuilds the same write as an update: same event.
    assert!(!guard.admit(&event(Some((6, 0)), "a", WriteOp::Update)));
    // A later write of the same row in the same record is another event.
    assert!(guard.admit(&event(Some((6, 1)), "a", WriteOp::Update)));
    assert!(guard.admit(&event(Some((6, 0)), "a", WriteOp::Delete)));
}

#[test]
fn an_event_at_or_below_the_prefix_was_delivered() {
    let mut guard = DeliveryGuard::new(Lsn::new(5));
    assert!(!guard.admit(&event(Some((5, 0)), "a", WriteOp::Insert)));
    assert!(!guard.admit(&event(Some((3, 0)), "a", WriteOp::Insert)));
}

#[test]
fn an_event_with_no_record_is_always_delivered() {
    let mut guard = DeliveryGuard::new(Lsn::new(5));
    assert!(guard.admit(&event(None, "a", WriteOp::Update)));
    assert!(guard.admit(&event(None, "a", WriteOp::Update)));
}

#[test]
fn advancing_the_prefix_forgets_what_it_covers() {
    let mut guard = DeliveryGuard::new(Lsn::ZERO);
    assert!(guard.admit(&event(Some((3, 0)), "a", WriteOp::Insert)));
    assert!(guard.admit(&event(Some((7, 0)), "b", WriteOp::Insert)));
    assert!(guard.advance_safe(Lsn::new(5)));
    assert_eq!(guard.remembered(), 1);
    assert!(!guard.admit(&event(Some((7, 0)), "b", WriteOp::Insert)));
    assert!(!guard.advance_safe(Lsn::new(4)));
    assert_eq!(guard.safe(), Lsn::new(5));
}
