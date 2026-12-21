use super::*;

fn make_breaker() -> CircuitBreaker {
    CircuitBreaker::new(
        256,
        Duration::from_secs(60),
        50,                       // 50%
        Duration::from_millis(1), // short for tests
        4,
    )
}

#[test]
fn circuit_breaker_opens_at_50pct_retry_ratio() {
    let mut cb = make_breaker();
    // 5 successes + 5 retries = 50% → should trip at the 6th retry
    // when the window has 10 events with 5/10 retries.
    // Actually with threshold = 50%, ratio >= 0.5 trips: 5/10 = 0.5.
    for _ in 0..5 {
        cb.record_success();
    }
    // At 4 retries: 4/9 = 0.44 < 0.5 — still closed.
    for _ in 0..4 {
        cb.record_retry();
    }
    assert_eq!(cb.state(), CircuitState::Closed);
    // 5th retry: 5/10 = 0.5 >= 0.5 → open.
    cb.record_retry();
    assert_eq!(cb.state(), CircuitState::Open);
}

#[test]
fn circuit_breaker_half_opens_after_window() {
    // The open window must comfortably exceed the time it takes to force the
    // breaker open, or the window elapses mid-setup under parallel test load
    // and the breaker reads HalfOpen before the Open assertion runs.
    const OPEN_WINDOW: Duration = Duration::from_millis(100);
    let mut cb = CircuitBreaker::new(256, Duration::from_secs(60), 50, OPEN_WINDOW, 4);
    // Force open.
    for _ in 0..10 {
        cb.record_retry();
    }
    assert_eq!(cb.state(), CircuitState::Open);

    std::thread::sleep(OPEN_WINDOW + Duration::from_millis(50));

    assert_eq!(cb.state(), CircuitState::HalfOpen);
}

#[test]
fn circuit_breaker_closes_after_4_successes() {
    let mut cb = CircuitBreaker::new(
        256,
        Duration::from_secs(60),
        50,
        Duration::from_millis(1),
        4,
    );
    // Force open.
    for _ in 0..10 {
        cb.record_retry();
    }
    std::thread::sleep(Duration::from_millis(5));
    assert_eq!(cb.state(), CircuitState::HalfOpen);

    // 3 successes: still HalfOpen.
    for _ in 0..3 {
        cb.record_success();
    }
    assert_eq!(cb.state(), CircuitState::HalfOpen);

    // 4th success: closes.
    cb.record_success();
    assert_eq!(cb.state(), CircuitState::Closed);
}
