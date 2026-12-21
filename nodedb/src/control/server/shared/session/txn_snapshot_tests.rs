use super::*;

fn shared_state(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("state")
}

/// The block takes its snapshot at its first statement, keeps it for
/// every later statement, and drops it at COMMIT and at ROLLBACK.
#[tokio::test]
async fn the_snapshot_is_taken_at_the_first_statement_and_cleared_at_the_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = shared_state(&dir);
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5200".parse().expect("addr");
    store.ensure_session(addr);
    let id = SessionId::from(&addr);

    assert_eq!(
        ensure_txn_snapshot(&store, id, &state)
            .await
            .expect("autocommit"),
        None,
        "an autocommit statement takes no snapshot"
    );

    store.begin(addr).expect("begin");
    assert_eq!(store.tx_snapshot(addr), None, "BEGIN takes no snapshot");
    let first = ensure_txn_snapshot(&store, id, &state)
        .await
        .expect("first statement")
        .expect("a block statement reads a snapshot");
    assert_eq!(store.tx_snapshot(addr), Some(first));
    // A write after the snapshot stamps above it.
    let later_write = state.wal.ordinal_clock().next_ordinal();
    assert!(later_write > first.ordinal);
    let second = ensure_txn_snapshot(&store, id, &state)
        .await
        .expect("second statement");
    assert_eq!(second, Some(first), "every statement reads one snapshot");
    assert_eq!(
        first.scope(),
        SystemTimeScope::TxnSnapshot {
            ordinal: first.ordinal,
            cut_marker: first.cut_marker,
        }
    );

    store.commit(addr);
    assert_eq!(store.tx_snapshot(addr), None, "COMMIT drops the snapshot");

    store.begin(addr).expect("begin");
    let next = ensure_txn_snapshot(&store, id, &state)
        .await
        .expect("next block")
        .expect("a new block reads a snapshot");
    assert!(
        next.ordinal > first.ordinal,
        "a new block takes a new snapshot"
    );
    store.rollback(addr).expect("rollback");
    assert_eq!(store.tx_snapshot(addr), None, "ROLLBACK drops the snapshot");
}

/// A snapshot installs only inside an open block, and the first install
/// wins.
#[test]
fn only_an_open_block_installs_a_snapshot_once() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5201".parse().expect("addr");
    store.ensure_session(addr);
    let cut = TxnSnapshotCut {
        ordinal: 7,
        cut_marker: 0,
    };
    assert_eq!(store.install_tx_snapshot(addr, cut, None), None);
    store.begin(addr).expect("begin");
    assert_eq!(store.install_tx_snapshot(addr, cut, None), Some(cut));
    let other = TxnSnapshotCut {
        ordinal: 9,
        cut_marker: 0,
    };
    assert_eq!(store.install_tx_snapshot(addr, other, None), Some(cut));
    assert_eq!(cut.statement_cap(), StatementCap { cap: 7, marker: 0 });
}
