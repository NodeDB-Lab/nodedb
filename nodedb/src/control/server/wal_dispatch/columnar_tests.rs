use super::*;
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, PhysicalPlan};

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

fn has_record_of_type(wal: &WalManager, record_type: nodedb_wal::record::RecordType) -> bool {
    wal.sync().expect("sync wal");
    wal.replay().expect("read wal").into_iter().any(|r| {
        nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
    })
}

#[test]
fn insert_appends_timeseries_batch_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: vec![1, 2, 3],
        format: "msgpack".to_string(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: vec![],
        surrogates: vec![],
        schema_bytes: vec![],
        provenance: None,
        wal_lsn: None,
        system_from: Some(1_700_000_000_000_000_042),
        restored_versions: vec![],
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: vec![],
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Insert must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::TimeseriesBatch
    ));
    // The record carries the stamp, so replay stamps what the live
    // insert stamped.
    let record = wal
        .replay()
        .expect("read wal")
        .into_iter()
        .find(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type())
                == Some(nodedb_wal::record::RecordType::TimeseriesBatch)
        })
        .expect("batch record");
    let decoded = crate::wal::decode_batch_record(&record.payload).expect("decode");
    assert_eq!(decoded.system_from, Some(1_700_000_000_000_000_042));
}

#[test]
fn truncate_appends_columnar_truncate_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Columnar(ColumnarOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        restart_identity: true,
        system_from: None,
        erase_history: false,
        provenance: None,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Truncate must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::ColumnarTruncate
    ));
}

#[test]
fn scan_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Columnar(ColumnarOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        projection: vec![],
        limit: 10,
        filters: vec![],
        rls_filters: vec![],
        sort_keys: vec![],
        system_time: Default::default(),
        valid_at_ms: None,
        prefilter: None,
        computed_columns: vec![],
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_none(), "Scan must produce no durable LSN");
}
