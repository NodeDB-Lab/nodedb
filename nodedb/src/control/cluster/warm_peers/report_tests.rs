use super::*;

#[test]
fn empty_report_is_complete_and_unsuccessful() {
    let r = PeerWarmReport::empty();
    assert!(r.is_complete());
    assert!(!r.is_success());
}

#[test]
fn complete_report() {
    let r = PeerWarmReport {
        attempted: 2,
        succeeded: vec![1, 2],
        failed: vec![],
        elapsed: Duration::from_millis(50),
    };
    assert!(r.is_complete());
    assert!(r.is_success());
}

#[test]
fn partial_failure_not_complete() {
    let r = PeerWarmReport {
        attempted: 3,
        succeeded: vec![1],
        failed: vec![(2, "timeout".into()), (3, "refused".into())],
        elapsed: Duration::from_millis(2000),
    };
    assert!(!r.is_complete());
    assert!(r.is_success());
}

#[test]
fn display_includes_failures() {
    let r = PeerWarmReport {
        attempted: 2,
        succeeded: vec![1],
        failed: vec![(2, "connection refused".into())],
        elapsed: Duration::from_millis(100),
    };
    let s = r.to_string();
    assert!(s.contains("1/2 succeeded"));
    assert!(s.contains("node 2"));
    assert!(s.contains("connection refused"));
}
