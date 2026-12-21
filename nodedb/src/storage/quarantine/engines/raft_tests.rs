use super::*;

#[test]
fn empty_data_triggers_quarantine_path() {
    let reg = Arc::new(QuarantineRegistry::new());
    // Empty → Truncated (CRC-class).
    let r1 = decode_snapshot_chunk_with_quarantine(&reg, &[], 1, 0);
    assert!(matches!(r1, Err(RaftOrQuarantine::Framing(_))));

    let r2 = decode_snapshot_chunk_with_quarantine(&reg, &[], 1, 0);
    assert!(matches!(r2, Err(RaftOrQuarantine::Quarantined(_))));
}
