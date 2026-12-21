use nodedb_cluster::CalvinSubmitInbox;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::ErrorCode;
use crate::wal::WalManager;

/// A forward with a spent budget is refused unsubmitted. The coordinator
/// sees a definite refusal, never a 1 ms wait that ends unknown.
#[tokio::test]
async fn a_spent_budget_is_refused_before_the_submit() {
    let dir = tempfile::tempdir().unwrap();
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).unwrap());
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).unwrap();

    let reply = RegistryCalvinSubmitInbox::new(state)
        .on_submit_calvin_inbox(SubmitCalvinInboxRequest {
            tx_class_bytes: Vec::new(),
            deadline_remaining_ms: 0,
            trace_id: [0u8; 16],
        })
        .await;
    let refusal = reply.error.expect("a spent budget is refused");
    assert!(
        matches!(
            crate::Error::from(refusal),
            crate::Error::DataPlane(ErrorCode::ExpiredBeforeExecution)
        ),
        "a spent budget must come back as ExpiredBeforeExecution"
    );
    assert_eq!(reply.inbox_seq, 0);
}
