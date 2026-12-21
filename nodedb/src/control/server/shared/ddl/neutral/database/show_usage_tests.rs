use super::*;

#[test]
fn percent_unlimited_renders_na() {
    assert_eq!(format_percent(0, 100), "n/a");
    assert_eq!(format_percent(0, 0), "n/a");
}

#[test]
fn percent_basic_arithmetic() {
    assert_eq!(format_percent(100, 25), "25%");
    assert_eq!(format_percent(100, 100), "100%");
    assert_eq!(format_percent(100, 200), "200%"); // over-budget surfaces, never silently clamped
    assert_eq!(format_percent(1000, 0), "0%");
}

#[test]
fn percent_does_not_overflow_on_max() {
    // Both at u64::MAX: 100 * MAX / MAX = 100. Pre-u64 arithmetic would overflow.
    assert_eq!(format_percent(u64::MAX, u64::MAX), "100%");
}
