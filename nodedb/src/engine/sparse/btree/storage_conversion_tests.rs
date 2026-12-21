use super::*;

fn engine() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open");
    (engine, dir)
}

#[test]
fn a_record_round_trips_inside_a_transaction_and_lists_by_tenant() {
    let (engine, _dir) = engine();
    let record = StorageConversionRecord {
        generation: 3,
        incarnation: Hlc::new(9, 0),
        target: StorageMode::Schemaless,
    };
    let txn = engine.begin_write().expect("txn");
    engine
        .put_storage_conversion_in_txn(&txn, 0, 7, "docs", &record)
        .expect("put");
    txn.commit().expect("commit");

    assert_eq!(
        engine.get_storage_conversion(0, 7, "docs").expect("get"),
        Some(record)
    );
    assert_eq!(
        engine.get_storage_conversion(0, 8, "docs").expect("get"),
        None
    );
    let listed = engine.storage_conversions_for_tenant(0, 7).expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, "0:7:docs");

    engine.delete_storage_conversion(0, 7, "docs").expect("del");
    assert_eq!(
        engine.get_storage_conversion(0, 7, "docs").expect("get"),
        None
    );
}
