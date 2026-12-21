use super::*;

fn key(core: u32, lsn: u64) -> SinkEventKey {
    SinkEventKey {
        core,
        lsn,
        occurrence: 0,
        delete: false,
        collection: "orders".into(),
        row_kind: 0,
        row: "o-1".into(),
    }
}

#[test]
fn a_detail_carries_its_key() {
    let detail = format!("INSERT orders:o-1 lsn=7{}", detail_suffix(&key(1, 7)));
    assert_eq!(key_of(&detail), Some(key(1, 7)));
    assert_eq!(key_of("INSERT orders:o-1 lsn=7"), None);
}

#[test]
fn keys_at_or_below_a_watermark_are_dropped() {
    let audited = AuditedKeys::default();
    audited
        .keys
        .lock()
        .expect("lock")
        .extend([key(0, 5), key(0, 9), key(1, 5)]);
    audited.prune(0, 5);
    assert!(!audited.contains(&key(0, 5)));
    assert!(audited.contains(&key(0, 9)));
    assert!(audited.contains(&key(1, 5)));
}
