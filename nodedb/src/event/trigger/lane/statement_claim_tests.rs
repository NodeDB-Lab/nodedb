use super::*;
use crate::event::types::{EventSource, WriteOp};

#[test]
fn statement_triggers_claim_once_per_write_and_scope() {
    let mut claims = StatementClaims::default();
    let lease = (1, 4);
    let mut insert_event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
    insert_event.op = WriteOp::Insert;
    insert_event.source = EventSource::User;

    assert!(claims.claim(2, lease, CdcOffset::data_event(0, 10, 1), &insert_event));
    assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 2), &insert_event));
    assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 3), &insert_event));

    let mut update_event = insert_event.clone();
    update_event.op = WriteOp::Update;
    assert!(claims.claim(2, lease, CdcOffset::data_event(0, 10, 4), &update_event));
    assert!(!claims.claim(2, lease, CdcOffset::data_event(0, 10, 5), &update_event));

    // Next write index and new lease each claim again.
    assert!(claims.claim(2, lease, CdcOffset::data_event(0, 11, 1), &insert_event));
    assert!(claims.claim(2, (1, 5), CdcOffset::data_event(0, 11, 2), &insert_event));
}
