use super::super::durability_test_support::{applying_proposer, authorized_write, fixture};
use super::dispatch_sync_payload;

/// The payload a peer is acked off is the applied entry's payload.
#[tokio::test]
async fn the_payload_is_the_applied_entrys() {
    let (state, _side, _directory) = fixture();
    crate::control::vshard_admission::install_async_raft_proposer(
        &state,
        crate::control::vshard_admission::applying_submit(applying_proposer()),
    )
    .expect("install proposer");
    let authorized = authorized_write(&state);

    let payload = dispatch_sync_payload(&state, authorized)
        .await
        .expect("the proposal applies");

    assert_eq!(payload, b"applied".to_vec());
}

/// A state `start_raft` never ran on refuses the write.
#[tokio::test]
async fn a_state_without_a_proposer_refuses_the_write() {
    let (state, _side, _directory) = fixture();
    let authorized = authorized_write(&state);

    let result = dispatch_sync_payload(&state, authorized).await;

    assert!(
        matches!(result, Err(crate::Error::Internal { .. })),
        "got {result:?}"
    );
}
