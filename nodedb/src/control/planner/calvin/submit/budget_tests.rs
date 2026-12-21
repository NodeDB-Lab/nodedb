use std::time::Duration;

use super::*;

use crate::control::server::shared::session::{conn_scope, deadline, statement_deadline};

/// A statement with 100 ms left forwards at most 100 ms, under a node
/// default of 30 s.
#[tokio::test]
async fn the_budget_ends_within_the_statement_deadline() {
    conn_scope::scoped(async {
        let _statement = deadline::enter(Some(Duration::from_millis(100)), 30);
        let at = tokio::time::Instant::from_std(statement_deadline(30));
        let budget = budget_ms_until(at).expect("a live budget");
        assert!(
            budget <= 100,
            "budget {budget} ms exceeds the statement's 100 ms"
        );
        assert!(budget > 0);
    })
    .await;
}

/// A spent statement sends nothing. Its refusal is definite.
#[tokio::test]
async fn a_spent_statement_is_refused_before_it_goes_out() {
    let error =
        budget_ms_until(tokio::time::Instant::now()).expect_err("a spent budget is refused");
    let crate::Error::DataPlane(code) = &error else {
        panic!("expected a Data-Plane verdict, got {error:?}");
    };
    assert_eq!(code, &ErrorCode::ExpiredBeforeExecution);
    assert!(crate::control::server::dispatch_utils::write_definitely_not_applied(code));
}
