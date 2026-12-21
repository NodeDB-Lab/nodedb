use super::*;

#[test]
fn captures_store_load_and_clear() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = SparseEngine::open(&dir.path().join("s.redb")).unwrap();
    let txn = sparse.begin_write().unwrap();
    sparse
        .put_write_set_capture_in_txn(&txn, 7, b"seven")
        .unwrap();
    sparse
        .put_write_set_capture_in_txn(&txn, 9, b"nine")
        .unwrap();
    txn.commit().unwrap();
    assert_eq!(
        sparse.load_write_set_captures().unwrap(),
        [(7, b"seven".to_vec()), (9, b"nine".to_vec())]
    );

    let txn = sparse.begin_write().unwrap();
    sparse.remove_write_set_captures_in_txn(&txn, &[7]).unwrap();
    txn.commit().unwrap();
    assert_eq!(sparse.load_write_set_captures().unwrap().len(), 1);

    sparse.clear_write_set_captures().unwrap();
    assert!(sparse.load_write_set_captures().unwrap().is_empty());
}
