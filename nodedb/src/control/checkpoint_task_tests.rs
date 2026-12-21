use super::*;

#[test]
fn wal_pressure_below_threshold_does_not_trigger() {
    let backoff = Duration::from_secs(5);
    assert!(!should_trigger_wal_pressure(1023, 1024, None, backoff,));
    assert!(!should_trigger_wal_pressure(
        0,
        1024,
        Some(Duration::from_secs(60)),
        backoff,
    ));
}

#[test]
fn wal_pressure_at_or_above_threshold_triggers_initially() {
    let backoff = Duration::from_secs(5);
    assert!(should_trigger_wal_pressure(1024, 1024, None, backoff));
    assert!(should_trigger_wal_pressure(2048, 1024, None, backoff));
}

#[test]
fn wal_pressure_respects_backoff_suppression_and_expiry() {
    let backoff = Duration::from_secs(10);
    assert!(!should_trigger_wal_pressure(
        2048,
        1024,
        Some(Duration::from_secs(9)),
        backoff,
    ));
    assert!(should_trigger_wal_pressure(
        2048,
        1024,
        Some(Duration::from_secs(10)),
        backoff,
    ));
    assert!(should_trigger_wal_pressure(
        2048,
        1024,
        Some(Duration::from_secs(15)),
        backoff,
    ));
}

#[test]
fn wal_pressure_backoff_doubles_on_zero_reclaim_and_resets_on_reclaim() {
    let base = Duration::from_secs(5);
    let max = Duration::from_secs(15);

    // Zero-reclaim cycles double backoff up to interval cap.
    let b1 = next_pressure_backoff(base, 0, base, max);
    assert_eq!(b1, Duration::from_secs(10));
    let b2 = next_pressure_backoff(b1, 0, base, max);
    assert_eq!(b2, Duration::from_secs(15));
    let b3 = next_pressure_backoff(b2, 0, base, max);
    assert_eq!(b3, Duration::from_secs(15));

    // While backed off at 15s, an elapsed time of 5s is suppressed.
    assert!(!should_trigger_wal_pressure(
        4096,
        1024,
        Some(Duration::from_secs(5)),
        b3,
    ));

    // A cycle that reclaims bytes resets backoff to `base`, so 5s triggers again.
    let reset = next_pressure_backoff(b3, 1024 * 1024, base, max);
    assert_eq!(reset, base);
    assert!(should_trigger_wal_pressure(
        4096,
        1024,
        Some(Duration::from_secs(5)),
        reset,
    ));
}
