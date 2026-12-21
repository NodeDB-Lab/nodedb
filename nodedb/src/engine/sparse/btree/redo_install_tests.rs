use super::*;

fn targets_of(sparse: &SparseEngine, lsn: u64) -> Vec<Vec<u8>> {
    let mut rows = Vec::new();
    sparse
        .scan_install_targets(lsn, |bytes| {
            rows.push(bytes.to_vec());
            Ok(())
        })
        .unwrap();
    rows
}

#[test]
fn install_rows_store_scan_and_drop_by_lsn() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = SparseEngine::open(&dir.path().join("s.redb")).unwrap();
    let txn = sparse.begin_write().unwrap();
    sparse.put_fold_ledger_in_txn(&txn, 7, 2).unwrap();
    sparse.put_fold_ledger_in_txn(&txn, 9, 1).unwrap();
    sparse
        .put_install_target_in_txn(&txn, 7, 1, 0, b"op1")
        .unwrap();
    sparse
        .put_install_target_in_txn(&txn, 7, 0, 1, b"op0-second")
        .unwrap();
    sparse
        .put_install_target_in_txn(&txn, 7, 0, 0, b"op0-first")
        .unwrap();
    sparse
        .put_install_target_in_txn(&txn, 9, 0, 0, b"nine")
        .unwrap();
    sparse.put_install_cursor_in_txn(&txn, 7, b"at7").unwrap();
    sparse.put_install_cursor_in_txn(&txn, 9, b"at9").unwrap();
    txn.commit().unwrap();

    assert_eq!(
        sparse.load_install_cursors().unwrap(),
        [(7, b"at7".to_vec()), (9, b"at9".to_vec())]
    );
    assert_eq!(sparse.load_fold_ledgers().unwrap(), [(7, 2), (9, 1)]);
    assert_eq!(
        targets_of(&sparse, 7),
        [
            b"op0-first".to_vec(),
            b"op0-second".to_vec(),
            b"op1".to_vec()
        ],
        "every write stays, in write order"
    );
    assert_eq!(targets_of(&sparse, 9), [b"nine".to_vec()]);
    assert!(targets_of(&sparse, 8).is_empty());

    let txn = sparse.begin_write().unwrap();
    sparse.remove_redo_install_in_txn(&txn, &[7]).unwrap();
    txn.commit().unwrap();
    assert_eq!(sparse.load_fold_ledgers().unwrap(), [(9, 1)]);
    assert_eq!(
        sparse.load_install_cursors().unwrap(),
        [(9, b"at9".to_vec())]
    );
    assert!(targets_of(&sparse, 7).is_empty());
    assert_eq!(targets_of(&sparse, 9), [b"nine".to_vec()]);
}

#[test]
fn a_rewind_keeps_the_ledger_and_targets_below_it() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = SparseEngine::open(&dir.path().join("s.redb")).unwrap();
    let txn = sparse.begin_write().unwrap();
    sparse.put_fold_ledger_in_txn(&txn, 7, 4).unwrap();
    for op in 0..4u64 {
        sparse
            .put_install_target_in_txn(&txn, 7, op, 0, format!("op{op}").as_bytes())
            .unwrap();
    }
    sparse
        .put_install_target_in_txn(&txn, 8, 3, 0, b"eight")
        .unwrap();
    txn.commit().unwrap();

    let txn = sparse.begin_write().unwrap();
    sparse.rewind_fold_ledger_in_txn(&txn, 7, 2).unwrap();
    txn.commit().unwrap();
    assert_eq!(sparse.load_fold_ledgers().unwrap(), [(7, 2)]);
    assert_eq!(targets_of(&sparse, 7), [b"op0".to_vec(), b"op1".to_vec()]);
    assert_eq!(targets_of(&sparse, 8), [b"eight".to_vec()]);

    let txn = sparse.begin_write().unwrap();
    sparse.rewind_fold_ledger_in_txn(&txn, 7, 0).unwrap();
    txn.commit().unwrap();
    assert!(sparse.load_fold_ledgers().unwrap().is_empty());
    assert!(targets_of(&sparse, 7).is_empty());
}
