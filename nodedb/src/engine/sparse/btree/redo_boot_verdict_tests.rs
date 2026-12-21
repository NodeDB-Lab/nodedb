use super::*;

#[test]
fn verdicts_store_load_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    assert!(sparse.load_boot_verdicts().unwrap().is_empty());
    sparse
        .put_boot_verdicts(&[(9, b"at9".to_vec()), (7, b"at7".to_vec())])
        .unwrap();
    assert_eq!(
        sparse.load_boot_verdicts().unwrap(),
        vec![(7, b"at7".to_vec()), (9, b"at9".to_vec())]
    );
    sparse.remove_boot_verdicts(&[7]).unwrap();
    assert_eq!(
        sparse.load_boot_verdicts().unwrap(),
        vec![(9, b"at9".to_vec())]
    );
}
