use super::*;

#[test]
fn entry_serialization_roundtrip() {
    let entry = committed("invoice_seq", 42, "admin", 4, 1);
    let bytes = zerompk::to_msgpack_vec(&entry).unwrap();
    let decoded: SequenceLogEntry = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded.sequence_name, "invoice_seq");
    assert_eq!(decoded.value, 42);
    assert_eq!(decoded.status, ReservationStatus::Committed);
    assert_eq!(decoded.database_id, 4);
    assert_eq!(decoded.tenant_id, 1);
}

#[test]
fn status_display() {
    assert_eq!(ReservationStatus::Committed.to_string(), "committed");
    assert_eq!(ReservationStatus::RolledBack.to_string(), "rolled_back");
    assert_eq!(
        ReservationStatus::CrashRecycled.to_string(),
        "crash_recycled"
    );
}
