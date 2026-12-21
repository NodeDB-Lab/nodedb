use super::*;

#[test]
fn hard_quota_blocks() {
    let mgr = QuotaManager::new();
    mgr.define_quota(QuotaDefinition {
        scope_name: "free".into(),
        max_tokens: 100,
        period_secs: 86400,
        enforcement: QuotaEnforcement::Hard,
        warning_threshold: 0.8,
    })
    .expect("define quota in test");

    // Use 90 tokens.
    mgr.record_usage("free", "u1", 90, 1_000);
    assert!(mgr.check_quota("free", "u1", 5, 1_000).is_ok());

    // Try to use 20 more → exceeds 100.
    assert!(mgr.check_quota("free", "u1", 20, 1_000).is_err());
}

#[test]
fn soft_quota_allows() {
    let mgr = QuotaManager::new();
    mgr.define_quota(QuotaDefinition {
        scope_name: "free".into(),
        max_tokens: 100,
        period_secs: 86400,
        enforcement: QuotaEnforcement::Soft,
        warning_threshold: 0.8,
    })
    .expect("define quota in test");

    mgr.record_usage("free", "u1", 200, 1_000);
    assert!(mgr.check_quota("free", "u1", 1, 1_000).is_ok()); // Soft = allow.
}

#[test]
fn no_quota_allows_all() {
    let mgr = QuotaManager::new();
    assert!(mgr.check_quota("nonexistent", "u1", 999999, 0).is_ok());
}

#[test]
fn quota_status() {
    let mgr = QuotaManager::new();
    mgr.define_quota(QuotaDefinition {
        scope_name: "pro".into(),
        max_tokens: 1000,
        period_secs: 86400,
        enforcement: QuotaEnforcement::Hard,
        warning_threshold: 0.8,
    })
    .expect("define quota in test");
    mgr.record_usage("pro", "u1", 500, 1_000);

    let status = mgr.get_status("pro", "u1", 1_000).unwrap();
    assert_eq!(status.used_tokens, 500);
    assert_eq!(status.remaining, 500);
    assert!(!status.exceeded);
    assert!(!status.warning);
}

#[test]
fn reset_period_clears() {
    let mgr = QuotaManager::new();
    mgr.record_usage("free", "u1", 100, 0);
    mgr.reset_period("free");

    let usage = mgr.usage.read().unwrap();
    assert!(!usage.contains_key("free:u1"));
}

/// The defect this rollover design fixes: the old implementation only
/// reset on a periodic 60-second sweep, so any `period_secs` under 60
/// silently rounded up to the sweep interval — a 10-second period
/// resets at ~60s and the caller gets six times the configured
/// allowance. Lazy rollover checks the boundary on every access instead,
/// so a sub-60s period rolls over exactly when it elapses, not on the
/// next sweep tick. This test fails against a sweep-based
/// implementation with a 60-second tick: at `now=1_011` (11 seconds
/// after the period started at 1_000) a sweep would not have fired yet.
#[test]
fn lazy_rollover_is_exact_for_sub_sixty_second_periods() {
    let mgr = QuotaManager::new();
    mgr.define_quota(QuotaDefinition {
        scope_name: "free".into(),
        max_tokens: 100,
        period_secs: 10,
        enforcement: QuotaEnforcement::Hard,
        warning_threshold: 0.8,
    })
    .expect("define quota in test");

    // First access establishes the period start — nothing has "elapsed"
    // yet (0 seconds), so usage is untouched.
    mgr.record_usage("free", "u1", 50, 1_000);
    assert_eq!(*mgr.usage.read().unwrap().get("free:u1").unwrap(), 50);

    // An access before period_secs has elapsed leaves usage untouched.
    assert_eq!(mgr.get_status("free", "u1", 1_005).unwrap().used_tokens, 50);

    // Once period_secs has elapsed since the period start, the very
    // next access — whether a read or a write — rolls the period over
    // before doing anything else.
    assert_eq!(mgr.get_status("free", "u1", 1_011).unwrap().used_tokens, 0);
}

/// `record_usage` itself must also observe the rollover, not just
/// `get_status` — a write into an already-expired period must land in
/// the fresh one, not accumulate into the stale one.
#[test]
fn record_usage_rolls_over_before_recording() {
    let mgr = QuotaManager::new();
    mgr.define_quota(QuotaDefinition {
        scope_name: "free".into(),
        max_tokens: 100,
        period_secs: 10,
        enforcement: QuotaEnforcement::Hard,
        warning_threshold: 0.8,
    })
    .expect("define quota in test");

    mgr.record_usage("free", "u1", 90, 1_000);
    // Past the period boundary — this write must land in a fresh period.
    mgr.record_usage("free", "u1", 5, 1_011);

    assert_eq!(
        mgr.get_status("free", "u1", 1_011).unwrap().used_tokens,
        5,
        "stale-period usage must not carry over into the new period"
    );
}

#[test]
fn usage_map_is_bounded_and_overflow_is_observable() {
    let mgr = QuotaManager::with_bounds(2);

    mgr.record_usage("free", "u1", 10, 0);
    mgr.record_usage("free", "u2", 10, 0);
    assert_eq!(mgr.dropped_usage_entries(), 0);
    assert_eq!(mgr.usage.read().unwrap().len(), 2);

    // A third distinct grantee exceeds the cap of 2.
    mgr.record_usage("free", "u3", 10, 0);
    assert_eq!(mgr.dropped_usage_entries(), 1);
    assert_eq!(mgr.usage.read().unwrap().len(), 2); // Map did not grow.
    assert!(!mgr.usage.read().unwrap().contains_key("free:u3"));

    // Existing grantee keys keep updating past the cap being hit.
    mgr.record_usage("free", "u1", 5, 0);
    assert_eq!(*mgr.usage.read().unwrap().get("free:u1").unwrap(), 15);
    assert_eq!(mgr.dropped_usage_entries(), 1); // No new drop for an existing key.

    // Further distinct grantees keep incrementing the drop counter.
    mgr.record_usage("free", "u4", 10, 0);
    assert_eq!(mgr.dropped_usage_entries(), 2);
}
