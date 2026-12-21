use super::*;

#[test]
fn fuel_exhaustion() {
    let mut budget = ExecutionBudget::new(3, 60).expect("valid budget");
    assert!(budget.consume_iteration().is_ok());
    assert!(budget.consume_iteration().is_ok());
    assert!(budget.consume_iteration().is_ok());
    assert!(budget.consume_iteration().is_err());
}

#[test]
fn timeout_not_expired() {
    let budget = ExecutionBudget::new(1000, 60).expect("valid budget");
    assert!(budget.check_timeout().is_ok());
}

#[test]
fn timeout_expired() {
    let budget = ExecutionBudget {
        fuel_remaining: 1000,
        deadline: Instant::now() - std::time::Duration::from_secs(1),
        max_iterations: 1000,
        timeout_secs: 0,
    };
    assert!(budget.check_timeout().is_err());
}

#[test]
fn trigger_default_allows_bounded_loops() {
    let mut budget = ExecutionBudget::trigger_default();
    for _ in 0..10_000 {
        budget.consume_iteration().unwrap();
    }
}

#[test]
fn overflowing_timeout_returns_error_instead_of_panicking() {
    assert!(matches!(
        ExecutionBudget::new(10, u64::MAX),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
}
