use super::*;

#[test]
fn gate_ok_when_indexes_match() {
    let g = AppliedIndexGate {
        cache_applied: 42,
        watcher_current: 42,
        gap: 0,
    };
    assert!(g.is_ok());
}

#[test]
fn gate_fails_on_gap() {
    let g = AppliedIndexGate {
        cache_applied: 10,
        watcher_current: 42,
        gap: 32,
    };
    assert!(!g.is_ok());
}
