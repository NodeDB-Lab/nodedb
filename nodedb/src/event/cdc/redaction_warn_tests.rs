use super::*;

/// A distinct tenant per test keeps the process-wide window independent of
/// what the other tests recorded.
#[test]
fn first_warn_passes_and_the_repeat_is_silenced() {
    assert!(should_warn(
        9_001,
        "users",
        WithheldReason::UnprovableEntitlement
    ));
    assert!(!should_warn(
        9_001,
        "users",
        WithheldReason::UnprovableEntitlement
    ));
}

/// The window is per collection and per reason: neither an event on another
/// collection nor a different failure may be swallowed by the first.
#[test]
fn collections_and_reasons_hold_independent_windows() {
    assert!(should_warn(
        9_002,
        "users",
        WithheldReason::UnprovableEntitlement
    ));
    assert!(should_warn(
        9_002,
        "orders",
        WithheldReason::UnprovableEntitlement
    ));
    assert!(should_warn(
        9_002,
        "users",
        WithheldReason::UnreadablePayload
    ));
}

/// An expired window warns again, so a condition that persists for hours
/// keeps reporting itself instead of falling silent after one line.
#[test]
fn an_expired_window_warns_again() {
    assert!(should_warn(
        9_003,
        "users",
        WithheldReason::UnprovableEntitlement
    ));
    {
        let mut windows = windows().lock().unwrap_or_else(|p| p.into_inner());
        let key = (
            9_003,
            "users".to_string(),
            WithheldReason::UnprovableEntitlement,
        );
        let expired = Instant::now() - WINDOW - Duration::from_secs(1);
        windows.insert(key, expired);
    }
    assert!(should_warn(
        9_003,
        "users",
        WithheldReason::UnprovableEntitlement
    ));
}
