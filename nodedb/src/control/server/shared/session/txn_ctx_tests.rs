use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn shared_state(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("txn-ctx.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

/// A block reads its snapshot. A statement outside a block reads the
/// current state.
#[tokio::test]
async fn a_block_reads_a_snapshot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let addr: std::net::SocketAddr = "127.0.0.1:5310".parse().expect("addr");

    let client = SessionStore::new();
    client.ensure_session(addr);
    let ctx = DmlTxnCtx {
        sessions: &client,
        session_id: SessionId::from(addr),
    };
    assert_eq!(ctx.txn_snapshot(&state).await.expect("idle"), None);
    client.begin(addr).expect("begin");
    assert!(
        ctx.txn_snapshot(&state).await.expect("block").is_some(),
        "a block reads its snapshot"
    );
}
