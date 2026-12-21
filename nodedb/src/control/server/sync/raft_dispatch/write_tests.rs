use super::super::durability_test_support::{
    COLLECTION, applying_proposer, authorized_write, fixture,
};
use super::dispatch_write_replicated;
use crate::control::server::shared::session::StatementDeadline;
use crate::event::EventSource;

/// A proposed write answers with the applied entry's payload.
#[tokio::test]
async fn a_proposed_write_answers_with_the_applied_payload() {
    let (state, _side, _directory) = fixture();
    crate::control::vshard_admission::install_async_raft_proposer(
        &state,
        crate::control::vshard_admission::applying_submit(applying_proposer()),
    )
    .expect("install proposer");
    let authorized = authorized_write(&state);

    let payload = dispatch_write_replicated(
        &state,
        COLLECTION,
        authorized,
        StatementDeadline::of_statement(&state),
        EventSource::CrdtSync,
    )
    .await
    .expect("the proposal applies");

    assert_eq!(payload, b"applied".to_vec());
}

/// A state `start_raft` never ran on has no proposer, so the write is
/// refused.
#[tokio::test]
async fn a_state_without_a_proposer_refuses_the_write() {
    let (state, _side, _directory) = fixture();
    let authorized = authorized_write(&state);

    let result = dispatch_write_replicated(
        &state,
        COLLECTION,
        authorized,
        StatementDeadline::of_statement(&state),
        EventSource::CrdtSync,
    )
    .await;

    assert!(
        matches!(result, Err(crate::Error::Internal { .. })),
        "got {result:?}"
    );
}
