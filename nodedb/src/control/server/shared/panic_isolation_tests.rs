use std::sync::Arc;

use tokio::sync::Semaphore;

use super::{ConnectionFutureOutcome, isolate_connection_future};

#[tokio::test]
async fn panic_becomes_typed_outcome_without_payload() {
    let outcome = isolate_connection_future(async {
        panic!("connection panic payload must remain private");
    })
    .await;

    assert!(matches!(outcome, ConnectionFutureOutcome::Panicked));
}

#[tokio::test]
async fn owned_permit_releases_during_panic_unwind() {
    let permits = Arc::new(Semaphore::new(1));
    let permit = permits
        .clone()
        .try_acquire_owned()
        .unwrap_or_else(|_| unreachable!());
    let outcome = isolate_connection_future(async move {
        let _permit = permit;
        panic!("connection panic payload must remain private");
    })
    .await;

    assert!(matches!(outcome, ConnectionFutureOutcome::Panicked));
    assert_eq!(permits.available_permits(), 1);
}

#[tokio::test]
async fn completed_output_is_preserved() {
    let outcome = isolate_connection_future(async { 42_u64 }).await;

    assert_eq!(outcome, ConnectionFutureOutcome::Completed(42));
}
