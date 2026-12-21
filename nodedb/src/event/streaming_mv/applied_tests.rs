use super::*;

fn key(lsn: u64) -> SinkEventKey {
    SinkEventKey {
        core: 0,
        lsn,
        occurrence: 0,
        delete: false,
        collection: "orders".into(),
        row_kind: 0,
        row: "o-1".into(),
    }
}

#[test]
fn an_event_applies_once() {
    let applied = MvAppliedKeys::default();
    let mut runs = 0;
    assert!(applied.apply_once(Some(&key(1)), || runs += 1));
    assert!(!applied.apply_once(Some(&key(1)), || runs += 1));
    assert!(applied.apply_once(None, || runs += 1));
    assert_eq!(runs, 2);
    applied.prune(0, 1);
    assert!(applied.apply_once(Some(&key(1)), || runs += 1));
}
