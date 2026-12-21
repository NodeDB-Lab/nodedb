use super::*;
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{QualifiedCollection, Surrogate};

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

fn last_record_of_type(
    wal: &WalManager,
    record_type: nodedb_wal::record::RecordType,
) -> nodedb_wal::WalRecord {
    wal.sync().expect("sync wal");
    wal.replay()
        .expect("read wal")
        .into_iter()
        .rfind(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
        })
        .expect("expected record of this type")
}

#[test]
fn point_put_appends_put_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        document_id: "u1".to_string(),
        value: vec![1, 2, 3],
        surrogate: Surrogate::new(5),
        pk_bytes: vec![],
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "PointPut must produce a durable LSN");

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::Put);
    let (collection, document_id, _value, _prov, surrogate) = zerompk::from_msgpack::<(
        String,
        String,
        Vec<u8>,
        Option<nodedb_types::sync::wire::SyncProvenance>,
        u32,
    )>(&record.payload)
    .expect("decode point put payload");
    assert_eq!(collection, "users");
    assert_eq!(document_id, "u1");
    assert_eq!(surrogate, 5);
}

#[test]
fn point_delete_appends_delete_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        document_id: "u1".to_string(),
        surrogate: Some(Surrogate::new(5)),
        pk_bytes: vec![],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "PointDelete must produce a durable LSN"
    );
    let _ = last_record_of_type(&wal, nodedb_wal::record::RecordType::Delete);
}

#[test]
fn index_build_appends_its_own_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::BackfillIndex {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        path: "$.email".to_string(),
        is_array: false,
        unique: true,
        case_insensitive: false,
        predicate: Some("active = true".to_string()),
        owner: nodedb_physical::physical_plan::DocIndexOwner::Named("by_email".into()),
        fence: nodedb_physical::physical_plan::DocIndexFence {
            incarnation: nodedb_types::Hlc::new(5, 0),
            descriptor_version: 3,
        },
    });
    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "an index build journals a record");
    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::DocumentIndexBuild);
    let decoded =
        crate::wal::DocumentIndexBuildRecord::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "users");
    assert_eq!(decoded.path, "$.email");
    assert!(decoded.unique);
    assert_eq!(decoded.predicate.as_deref(), Some("active = true"));
    assert_eq!(
        decoded.owner,
        nodedb_physical::physical_plan::DocIndexOwner::Named("by_email".into())
    );
    assert_eq!(decoded.fence.descriptor_version, 3);
}

#[test]
fn index_purge_appends_its_own_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::DropIndex {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        field: "$.email".to_string(),
        owner: nodedb_physical::physical_plan::DocIndexOwner::Declared,
        fence: nodedb_physical::physical_plan::DocIndexFence::default(),
    });
    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "an index purge journals a record");
    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::DocumentIndexRetire);
    let decoded =
        crate::wal::DocumentIndexRetireRecord::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "users");
    assert_eq!(decoded.field, "$.email");
    assert_eq!(
        decoded.owner,
        nodedb_physical::physical_plan::DocIndexOwner::Declared
    );
}

#[test]
fn read_op_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        field: "id".to_string(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_none(), "read op must produce no durable LSN");
}
