use std::time::Duration;

use super::*;

#[test]
fn default_cap_matches_max_tracked_buckets() {
    let limiter = LoginLimiter::new();
    assert_eq!(limiter.max_buckets, MAX_TRACKED_BUCKETS);
}

#[test]
fn refilled_buckets_at_cap_are_reclaimed_without_permanent_lockout() {
    let limiter = LoginLimiter::with_max_buckets(4);
    // Large ip_cap drives dos_ceiling = 400_000/min (~6666 tokens/sec) so a
    // 1-token DoS draw refills well past the 10ms refill threshold in 25ms.
    limiter.set_capacities(100_000, 100);

    for i in 1..=4 {
        assert!(matches!(
            limiter.check(&format!("10.0.0.{i}"), "user"),
            LoginRateLimitOutcome::Allowed
        ));
    }
    assert_eq!(limiter.active_buckets(), 4);

    std::thread::sleep(Duration::from_millis(25));

    // Table is at exact capacity (== max_buckets). `retain` must still run
    // before the cap guard and reclaim the refilled idle buckets.
    assert!(matches!(
        limiter.check("10.0.0.5", "user"),
        LoginRateLimitOutcome::Allowed
    ));
    assert_eq!(limiter.active_buckets(), 1);

    // Repeat a second fill-and-refill cycle to prove no permanent lockout.
    for i in 6..=8 {
        assert!(matches!(
            limiter.check(&format!("10.0.0.{i}"), "user"),
            LoginRateLimitOutcome::Allowed
        ));
    }
    assert_eq!(limiter.active_buckets(), 4);

    std::thread::sleep(Duration::from_millis(25));
    assert!(matches!(
        limiter.check("10.0.0.9", "user"),
        LoginRateLimitOutcome::Allowed
    ));
    assert_eq!(limiter.active_buckets(), 1);
}

#[test]
fn active_flood_bounds_memory_at_cap() {
    let limiter = LoginLimiter::with_max_buckets(4);
    // ip_cap = 1 => failure bucket refills at 1 token/minute (60s), so all
    // 4 buckets remain un-refilled throughout the test without timing races.
    limiter.set_capacities(1, 0);

    for i in 1..=4 {
        limiter.record_failure(&format!("10.1.0.{i}"), "");
    }
    assert_eq!(limiter.active_buckets(), 4);

    // During an active flood of un-refilled keys, new IPs fail closed with
    // retry_after = 1 and map size stays strictly bounded at max_buckets.
    match limiter.check("10.1.0.5", "user") {
        LoginRateLimitOutcome::IpExceeded { retry_after_secs } => {
            assert_eq!(retry_after_secs, 1);
        }
        other => panic!("expected IpExceeded during active flood, got {other:?}"),
    }
    assert_eq!(limiter.active_buckets(), 4);
    assert!(limiter.is_rate_limited("10.1.0.5", "user"));

    // Existing flooded key still keeps working without growing the map.
    assert!(limiter.is_rate_limited("10.1.0.1", "user"));
    assert_eq!(limiter.active_buckets(), 4);
}
