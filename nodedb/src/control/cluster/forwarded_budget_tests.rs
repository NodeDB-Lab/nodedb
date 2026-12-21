use std::time::Duration;

use super::*;
use crate::control::server::dispatch_utils::write_definitely_not_applied;

/// A spent budget comes back to the coordinator as a definite refusal.
#[test]
fn a_spent_budget_is_a_definite_refusal() {
    let refusal = hook_deadline(0).expect_err("a spent budget is refused");
    let crate::Error::DataPlane(code) = crate::Error::from(refusal) else {
        panic!("expected a Data-Plane verdict");
    };
    assert_eq!(code, ErrorCode::ExpiredBeforeExecution);
    assert!(write_definitely_not_applied(&code));
}

/// A live budget is used as it arrived, never stretched or floored.
#[tokio::test]
async fn a_live_budget_ends_within_what_arrived() {
    let before = tokio::time::Instant::now();
    let deadline = hook_deadline(50).expect("a live budget");
    assert!(deadline >= before + Duration::from_millis(50));
    assert!(deadline <= tokio::time::Instant::now() + Duration::from_millis(50));
}
