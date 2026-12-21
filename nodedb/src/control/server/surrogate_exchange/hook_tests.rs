use std::time::Duration;

use nodedb_types::WireBytes;

use super::*;
use crate::bridge::envelope::ErrorCode;

fn request(deadline_remaining_ms: u64) -> AssignSurrogateRequest {
    AssignSurrogateRequest {
        vshard_id: 3,
        database_id: 1,
        tenant_id: 2,
        collection: "people".into(),
        pks: vec![WireBytes::from(b"alice".to_vec())],
        deadline_remaining_ms,
        trace_id: [0u8; 16],
        lookup_only: false,
    }
}

/// The leader's deadline is the request's budget, not the leader's own
/// default. A 50 ms budget ends within 50 ms of its arrival.
#[tokio::test]
async fn the_leader_deadline_is_the_request_budget() {
    let before = tokio::time::Instant::now();
    let deadline = leader_deadline(&request(50)).expect("a live budget");
    assert!(deadline >= before + Duration::from_millis(50));
    assert!(deadline <= tokio::time::Instant::now() + Duration::from_millis(50));
}

/// A long budget is kept as it arrived, past the transport's short RPC
/// timeout.
#[tokio::test]
async fn a_long_request_budget_is_not_shortened() {
    let before = tokio::time::Instant::now();
    let deadline = leader_deadline(&request(120_000)).expect("a live budget");
    assert!(deadline >= before + Duration::from_secs(120));
}

/// A spent budget is refused before the leader runs anything.
#[test]
fn a_spent_request_budget_is_refused() {
    let refusal = leader_deadline(&request(0)).expect_err("a spent budget is refused");
    let crate::Error::DataPlane(code) = crate::Error::from(refusal) else {
        panic!("expected a Data-Plane verdict");
    };
    assert_eq!(code, ErrorCode::ExpiredBeforeExecution);
}
