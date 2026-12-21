use std::time::Duration;

use super::*;

/// The sequencer dropped the assignment of a submission it did not
/// sequence. The caller fails at once with a retryable refusal, long
/// before its deadline.
#[tokio::test]
async fn an_unsequenced_submission_is_a_retryable_refusal() {
    let registry = CalvinCompletionRegistry::new_detached();
    let rx = registry.register_submission(7);
    registry.drop_assignment(7);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3600);
    match await_assignment(&registry, 7, rx, deadline).await {
        Err(Error::RetryableRefusal { .. }) => {}
        other => panic!("expected a retryable refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn an_assigned_submission_returns_its_assignment() {
    let registry = CalvinCompletionRegistry::new_detached();
    let rx = registry.register_submission(3);
    registry.note_assigned(3, TxnId::new(5, 1), 2);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3600);
    let assignment = await_assignment(&registry, 3, rx, deadline)
        .await
        .expect("assigned");
    assert_eq!(assignment, (5, 1, 2));
}

/// A wait that reaches the deadline is an unknown outcome, never a
/// refusal: the submission can still be sequenced.
#[tokio::test]
async fn a_timed_out_wait_is_not_a_refusal() {
    let registry = CalvinCompletionRegistry::new_detached();
    let rx = registry.register_submission(8);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
    match await_assignment(&registry, 8, rx, deadline).await {
        Err(Error::DeadlineExceeded { .. }) => {}
        other => panic!("expected an unknown outcome, got {other:?}"),
    }
}
