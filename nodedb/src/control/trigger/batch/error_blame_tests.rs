use super::*;

#[test]
fn empty_accumulator() {
    let acc = ErrorAccumulator::new();
    assert!(!acc.has_errors());
    assert_eq!(acc.error_count(), 0);
    assert!(acc.to_combined_error().is_empty());
}

#[test]
fn record_and_report() {
    let mut acc = ErrorAccumulator::new();
    acc.record("doc-1", 0, "total cannot be negative");
    acc.record("doc-5", 4, "customer not active");
    assert!(acc.has_errors());
    assert_eq!(acc.error_count(), 2);
    let msg = acc.to_combined_error();
    assert!(msg.contains("2 row(s)"));
    assert!(msg.contains("doc-1"));
    assert!(msg.contains("doc-5"));
}

#[test]
fn success_mask() {
    let mut acc = ErrorAccumulator::new();
    acc.record("r2", 1, "bad");
    acc.record("r4", 3, "bad");
    let mask = acc.success_mask(5);
    assert_eq!(mask, vec![true, false, true, false, true]);
}

#[test]
fn combined_error_truncates_at_10() {
    let mut acc = ErrorAccumulator::new();
    for i in 0..15 {
        acc.record(&format!("r{i}"), i, "err");
    }
    let msg = acc.to_combined_error();
    assert!(msg.contains("15 row(s)"));
    assert!(msg.contains("and 5 more"));
}
