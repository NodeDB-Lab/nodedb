use super::*;

fn head(seq: u64, hash: &str) -> ChainHead {
    ChainHead {
        seq,
        hash: hash.to_string(),
    }
}

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    (engine, dir)
}

/// A chain head written inside a caller-owned transaction must be readable
/// after that transaction commits, and must survive reopening the database —
/// the whole point of persisting it.
#[test]
fn chain_heads_persist_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse.redb");
    {
        let engine = SparseEngine::open(&path).unwrap();
        let txn = engine.begin_write().unwrap();
        engine
            .put_chain_head_in_txn(&txn, 0, 1, "ledger", &head(7, "abc123"))
            .unwrap();
        txn.commit().unwrap();
    }
    let engine = SparseEngine::open(&path).unwrap();
    assert_eq!(
        engine.get_chain_head(0, 1, "ledger").unwrap(),
        Some(head(7, "abc123"))
    );
    let heads = engine.load_chain_heads().unwrap();
    assert_eq!(
        heads.get(&(
            nodedb_types::DatabaseId::new(0),
            nodedb_types::TenantId::new(1),
            "ledger".to_string()
        )),
        Some(&head(7, "abc123"))
    );
}

#[test]
fn chain_head_transaction_reads_include_pending_changes() {
    let (engine, _dir) = open_temp();
    let original = head(1, "h1");
    engine.put_chain_head(0, 1, "ledger", &original).unwrap();

    let txn = engine.begin_write().unwrap();
    assert_eq!(
        engine.get_chain_head_in_txn(&txn, 0, 1, "ledger").unwrap(),
        Some(original.clone())
    );
    assert_eq!(
        engine.get_chain_head_in_txn(&txn, 0, 1, "audit").unwrap(),
        None
    );

    let pending = head(2, "h2");
    engine
        .put_chain_head_in_txn(&txn, 0, 1, "ledger", &pending)
        .unwrap();
    assert_eq!(
        engine.get_chain_head_in_txn(&txn, 0, 1, "ledger").unwrap(),
        Some(pending)
    );
    assert_eq!(
        engine.get_chain_head(0, 1, "ledger").unwrap(),
        Some(original.clone())
    );

    engine
        .delete_chain_head_in_txn(&txn, 0, 1, "ledger")
        .unwrap();
    assert_eq!(
        engine.get_chain_head_in_txn(&txn, 0, 1, "ledger").unwrap(),
        None
    );
    assert_eq!(
        engine.get_chain_head(0, 1, "ledger").unwrap(),
        Some(original.clone())
    );

    txn.abort().unwrap();
    assert_eq!(
        engine.get_chain_head(0, 1, "ledger").unwrap(),
        Some(original)
    );
}

/// A dropped head must not be resurrected, and other heads stay.
#[test]
fn chain_heads_are_removable_per_collection() {
    let (engine, _dir) = open_temp();
    engine
        .put_chain_head(0, 1, "ledger", &head(1, "h1"))
        .unwrap();
    engine
        .put_chain_head(0, 1, "audit", &head(2, "h2"))
        .unwrap();
    engine
        .put_chain_head(0, 2, "ledger", &head(3, "h3"))
        .unwrap();

    engine.delete_chain_head(0, 1, "ledger").unwrap();
    assert_eq!(engine.get_chain_head(0, 1, "ledger").unwrap(), None);

    assert_eq!(
        engine.get_chain_head(0, 1, "audit").unwrap(),
        Some(head(2, "h2"))
    );
    assert_eq!(
        engine.get_chain_head(0, 2, "ledger").unwrap(),
        Some(head(3, "h3"))
    );
}
