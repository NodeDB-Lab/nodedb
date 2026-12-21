use super::*;
use std::thread;
use std::time::Duration;

#[test]
fn allows_up_to_burst() {
    let config = RateLimitConfig {
        rate_per_sec: 10.0,
        burst: 5,
    };
    let mut limiter = SyncRateLimiter::new(&config);

    // Should allow exactly `burst` mutations immediately.
    for _ in 0..5 {
        assert!(limiter.try_acquire().is_ok());
    }
    // 6th should fail.
    let err = limiter.try_acquire().unwrap_err();
    assert!(err >= 1); // retry_after_ms > 0
    assert_eq!(limiter.total_allowed(), 5);
    assert_eq!(limiter.total_throttled(), 1);
}

#[test]
fn refills_over_time() {
    let config = RateLimitConfig {
        rate_per_sec: 1000.0, // Fast refill for test.
        burst: 5,
    };
    let mut limiter = SyncRateLimiter::new(&config);

    // Drain all tokens.
    for _ in 0..5 {
        limiter.try_acquire().ok();
    }
    assert!(limiter.try_acquire().is_err());

    // Wait for refill (at 1000/s, 10ms = ~10 tokens, capped at burst=5).
    thread::sleep(Duration::from_millis(10));

    // Should have tokens again.
    assert!(limiter.try_acquire().is_ok());
}

#[test]
fn retry_after_is_reasonable() {
    let config = RateLimitConfig {
        rate_per_sec: 10.0,
        burst: 1,
    };
    let mut limiter = SyncRateLimiter::new(&config);
    limiter.try_acquire().ok(); // Consume the 1 token.

    let retry_ms = limiter.try_acquire().unwrap_err();
    // At 10/s, one token takes ~100ms. Allow some slack.
    assert!((1..=200).contains(&retry_ms), "retry_ms={retry_ms}");
}

#[test]
fn zero_rate_blocks_everything_after_burst() {
    let config = RateLimitConfig {
        rate_per_sec: 0.0,
        burst: 2,
    };
    let mut limiter = SyncRateLimiter::new(&config);
    assert!(limiter.try_acquire().is_ok());
    assert!(limiter.try_acquire().is_ok());
    // With rate=0, no refill ever happens.
    assert!(limiter.try_acquire().is_err());
}
