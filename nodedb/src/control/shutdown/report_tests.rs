use super::*;

#[test]
fn display_formats_clean_report() {
    let r = ShutdownReport {
        exited_clean: vec!["a", "b"],
        laggards: vec![],
        total: Duration::from_millis(12),
    };
    let s = r.to_string();
    assert!(s.contains("2 clean"));
    assert!(s.contains("0 laggards"));
    assert!(r.is_clean());
    assert_eq!(r.loop_count(), 2);
}

#[test]
fn display_formats_laggards() {
    let r = ShutdownReport {
        exited_clean: vec!["a"],
        laggards: vec![LaggardReport {
            name: "wal_catchup",
            uptime: Duration::from_secs(2),
            wait_elapsed: Duration::from_millis(900),
            aborted: true,
        }],
        total: Duration::from_millis(900),
    };
    let s = r.to_string();
    assert!(s.contains("1 clean"));
    assert!(s.contains("1 laggards"));
    assert!(s.contains("wal_catchup"));
    assert!(s.contains("uptime=2s"));
    assert!(s.contains("wait=900ms"));
    assert!(s.contains("aborted=true"));
    assert!(!r.is_clean());
    assert_eq!(r.loop_count(), 2);
}
