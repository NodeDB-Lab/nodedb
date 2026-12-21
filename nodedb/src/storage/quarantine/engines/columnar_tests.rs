use super::*;

#[test]
fn empty_bytes_triggers_quarantine_path() {
    let reg = Arc::new(QuarantineRegistry::new());
    let scope = CollectionScope::new(1, 1, "coll");
    // Empty bytes → TruncatedSegment (a CRC-class error). First call
    // returns a ColumnarError (first strike); second returns Quarantined.
    let r1 = open_segment_with_quarantine(&reg, &[], &scope, 1);
    assert!(matches!(r1, Err(ColumnarOrQuarantine::Columnar(_))));

    let r2 = open_segment_with_quarantine(&reg, &[], &scope, 1);
    assert!(matches!(r2, Err(ColumnarOrQuarantine::Quarantined(_))));
}
