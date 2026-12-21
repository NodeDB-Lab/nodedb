use super::*;
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{QualifiedCollection, Surrogate};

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
fn apply_appends_crdt_delta_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        delta: vec![9, 9, 9],
        peer_id: 1,
        mutation_id: 1,
        surrogate: Surrogate::new(3),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Apply must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtDelta
    ));
}

/// A CRDT truncate journals a document-op record, so replay removes the
/// rows from the Loro document and its projection.
#[test]
fn doc_truncate_appends_crdt_doc_op_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::DocTruncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: true,
        declared_primary_key: Some("id".to_string()),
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
        "DocTruncate must produce a durable LSN"
    );
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtDocOp
    ));
}

/// An apply without its row's surrogate is refused before any record is
/// written, so replay never meets a document delta it cannot project.
#[test]
fn apply_without_surrogate_is_refused_and_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        delta: vec![9, 9, 9],
        peer_id: 1,
        mutation_id: 1,
        surrogate: Surrogate::ZERO,
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    );
    assert!(outcome.is_err(), "an unbound apply must be refused");
    assert!(!has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtDelta
    ));
}

#[test]
fn list_insert_appends_crdt_list_op_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::ListInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        list_path: "blocks".to_string(),
        index: 0,
        fields: Vec::new(),
        surrogate: Surrogate::new(3),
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
        "ListInsert must produce a durable LSN"
    );
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtListOp
    ));
}

/// A list op without its document's surrogate is refused before any
/// record is written.
#[test]
fn list_op_without_surrogate_is_refused_and_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::ListDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        list_path: "blocks".to_string(),
        index: 0,
        surrogate: Surrogate::ZERO,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    );
    assert!(outcome.is_err(), "an unbound list op must be refused");
    assert!(!has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtListOp
    ));
}

#[test]
fn doc_upsert_appends_crdt_doc_op_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        fields: nodedb_physical::physical_plan::encode_fields_body(
            &std::collections::HashMap::from([("a".to_string(), nodedb_types::Value::Integer(1))]),
        )
        .expect("fields body encodes"),
        surrogate: Surrogate::new(3),
        partial: false,
        verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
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
        "DocUpsert must produce a durable LSN"
    );
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtDocOp
    ));
}

#[test]
fn read_op_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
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

#[test]
fn doc_delete_many_logs_only_bound_targets() {
    use nodedb_physical::physical_plan::CrdtDeleteTarget;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        targets: vec![
            CrdtDeleteTarget {
                document_id: "d1".to_string(),
                surrogate: Some(Surrogate::new(3)),
            },
            CrdtDeleteTarget {
                document_id: "ghost".to_string(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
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
        "DocDeleteMany with bound targets must produce a durable LSN"
    );
    wal.sync().expect("sync wal");
    let recs = wal.replay().expect("read wal");
    assert_eq!(recs.len(), 1);
    assert_eq!(
        nodedb_wal::record::RecordType::from_raw(recs[0].logical_record_type()),
        Some(nodedb_wal::record::RecordType::CrdtDocOp)
    );
    let decoded: crate::wal::CrdtDocOpWalRecord =
        zerompk::from_msgpack(&recs[0].payload).expect("decode");
    assert_eq!(
        decoded,
        crate::wal::CrdtDocOpWalRecord::DeleteMany {
            collection: "docs".to_string(),
            targets: vec![("d1".to_string(), 3)],
        }
    );
}

#[test]
fn doc_delete_many_with_no_bound_targets_appends_nothing() {
    use nodedb_physical::physical_plan::CrdtDeleteTarget;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        targets: vec![
            CrdtDeleteTarget {
                document_id: "g1".to_string(),
                surrogate: None,
            },
            CrdtDeleteTarget {
                document_id: "g2".to_string(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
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
        outcome.lsn.is_none(),
        "all-unbound DocDeleteMany must write no WAL record"
    );
    assert!(!has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::CrdtDocOp
    ));
}
