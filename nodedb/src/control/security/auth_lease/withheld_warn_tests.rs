use super::*;

#[test]
fn one_warning_per_node_per_window() {
    let warnings = WithheldWarnings::default();
    let start = Instant::now();
    assert!(warnings.should_warn(2, start));
    assert!(!warnings.should_warn(2, start + Duration::from_secs(1)));
    assert!(warnings.should_warn(3, start + Duration::from_secs(1)));
    assert!(warnings.should_warn(2, start + WARN_WINDOW));
}
