use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;

#[test]
fn admits_up_to_limit_then_denies() {
    let rl = PerConnectionRateLimiter::new(3, Duration::from_secs(60));
    assert_eq!(rl.admit("c"), RateLimitDecision::Allowed);
    assert_eq!(rl.admit("c"), RateLimitDecision::Allowed);
    assert_eq!(rl.admit("c"), RateLimitDecision::Allowed);
    assert_eq!(rl.admit("c"), RateLimitDecision::Denied);
}

#[test]
fn rate_limit_remains_enforced_after_panic_while_write_locked() {
    let limiter = PerConnectionRateLimiter::new(1, Duration::from_secs(60));
    let now = Instant::now();
    assert_eq!(limiter.admit_at("conn", now), RateLimitDecision::Allowed);

    let panic_result = catch_unwind(AssertUnwindSafe(|| {
        let _map = limiter.state.write();
        panic!("simulated interrupted session-handle rate-limit update");
    }));
    assert!(panic_result.is_err());

    // The prior admitted attempt remains counted, so the connection stays denied.
    assert_eq!(
        limiter.admit_at("conn", now + Duration::from_millis(1)),
        RateLimitDecision::Denied
    );
    // A later disconnect mutation clears the entry and permits a new connection.
    limiter.forget("conn");
    assert_eq!(
        limiter.admit_at("conn", now + Duration::from_millis(2)),
        RateLimitDecision::Allowed
    );
}

#[test]
fn sliding_window_replenishes_after_elapsed_time() {
    let rl = PerConnectionRateLimiter::new(2, Duration::from_millis(100));
    let t0 = Instant::now();
    assert_eq!(rl.admit_at("c", t0), RateLimitDecision::Allowed);
    assert_eq!(
        rl.admit_at("c", t0 + Duration::from_millis(10)),
        RateLimitDecision::Allowed
    );
    assert_eq!(
        rl.admit_at("c", t0 + Duration::from_millis(20)),
        RateLimitDecision::Denied
    );
    // Slide past the window.
    assert_eq!(
        rl.admit_at("c", t0 + Duration::from_millis(200)),
        RateLimitDecision::Allowed
    );
}

#[test]
fn denied_attempts_do_not_extend_punishment() {
    let rl = PerConnectionRateLimiter::new(2, Duration::from_millis(100));
    let t0 = Instant::now();
    rl.admit_at("c", t0);
    rl.admit_at("c", t0);
    // Hammer while denied — should not push any timestamp.
    for _ in 0..50 {
        assert_eq!(rl.admit_at("c", t0), RateLimitDecision::Denied);
    }
    assert_eq!(rl.attempts_in_window("c"), 2);
    // Window slides correctly despite the storm.
    assert_eq!(
        rl.admit_at("c", t0 + Duration::from_millis(200)),
        RateLimitDecision::Allowed
    );
}

#[test]
fn connections_are_isolated() {
    let rl = PerConnectionRateLimiter::new(1, Duration::from_secs(60));
    assert_eq!(rl.admit("a"), RateLimitDecision::Allowed);
    assert_eq!(rl.admit("a"), RateLimitDecision::Denied);
    assert_eq!(rl.admit("b"), RateLimitDecision::Allowed);
}

#[test]
fn forget_clears_state() {
    let rl = PerConnectionRateLimiter::new(1, Duration::from_secs(60));
    rl.admit("c");
    rl.forget("c");
    assert_eq!(rl.admit("c"), RateLimitDecision::Allowed);
}
