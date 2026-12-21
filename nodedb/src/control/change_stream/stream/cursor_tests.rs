use super::*;
use crate::control::change_stream::{ChangeEvent, ChangeOperation};
use crate::types::{DatabaseId, Lsn, TenantId};

fn event(
    partition: ChangePartition,
    position: CdcOffset,
    floor: CdcOffset,
) -> SequencedChangeEvent {
    SequencedChangeEvent::new(
        partition,
        position,
        floor,
        DatabaseId::DEFAULT,
        ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: nodedb_types::RowIdentity::from_user_key("a"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        },
    )
}

#[test]
fn token_round_trips_and_is_strict() {
    let mut cursor = ChangeCursor::default();
    cursor.raise(ChangePartition(3), CdcOffset::data_event(0, 42, 1));
    cursor.raise(ChangePartition(7), CdcOffset::data_event(0, 9, 1));
    let token = cursor.to_string();
    assert!(token.starts_with("v2:"));
    assert_eq!(token.parse::<ChangeCursor>(), Ok(cursor));
    assert_eq!("v2:".parse::<ChangeCursor>(), Ok(ChangeCursor::default()));
    for invalid in [
        "v1:000000000000000000000000000000ab:1",
        "v2:g01@0.1.2",
        "v2:g1@0.1",
        "v2:g1@0.1.2,g1@0.1.3",
        "v2:x1@0.1.2",
        "v2:l@0.1.2",
        "v2:l7@0.1.2",
        "v2:c1@0.1.2",
        "v2:g1@0.-1.2",
    ] {
        assert!(invalid.parse::<ChangeCursor>().is_err(), "{invalid}");
    }
}

#[test]
fn accept_delivers_new_events_and_skips_covered_ones() {
    let group = ChangePartition(1);
    let mut cursor = ChangeCursor::default();
    let first = event(group, CdcOffset::data_event(0, 5, 1), CdcOffset::ZERO);
    let second = event(group, CdcOffset::data_event(0, 6, 1), CdcOffset::ZERO);
    assert_eq!(cursor.accept(&first), CursorStep::Deliver);
    assert_eq!(cursor.accept(&second), CursorStep::Deliver);
    assert_eq!(cursor.accept(&first), CursorStep::Skip);
    assert!(cursor.covers(&second));
    // Another partition's positions never compare with this one.
    let other = event(
        ChangePartition(2),
        CdcOffset::data_event(0, 1, 1),
        CdcOffset::ZERO,
    );
    assert_eq!(cursor.accept(&other), CursorStep::Deliver);
}

#[test]
fn a_hole_above_the_cursor_resets() {
    let group = ChangePartition(1);
    let mut cursor = ChangeCursor::default();
    cursor.raise(group, CdcOffset::whole_index(10));
    let past_hole = event(
        group,
        CdcOffset::data_event(0, 30, 1),
        CdcOffset::whole_index(20),
    );
    assert_eq!(cursor.accept(&past_hole), CursorStep::Reset);
}
