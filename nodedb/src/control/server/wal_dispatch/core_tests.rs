use super::*;
use nodedb_physical::physical_plan::{SpatialOp, TextOp};
use nodedb_types::QualifiedCollection;
use nodedb_types::Surrogate;
use nodedb_types::geometry::{Geometry, SridGeometry};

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
fn committed_redo_apply_appends_its_redo_record_verbatim() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo");
    let plan = PhysicalPlan::Meta(
        nodedb_physical::physical_plan::MetaOp::ApplyTransactionRedo {
            redo: redo.clone(),
            collections: Vec::new(),
            sum_targets: Vec::new(),
            origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
            reads: Vec::new(),
            snapshot_ordinal: None,
            calvin: None,
            pins: Default::default(),
        },
    );

    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "the redo apply must mint an LSN");

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::TransactionRedo);
    assert_eq!(record.payload, redo);
}

#[test]
fn fts_index_doc_appends_and_decodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Text(TextOp::FtsIndexDoc {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        surrogate: Surrogate::new(7),
        fields: vec![("body".to_string(), "hello world".to_string())],
        provenance: None,
    });

    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "FtsIndexDoc must produce a durable LSN"
    );

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::FtsIndex);
    let decoded = nodedb_wal::record::FtsIndexPayload::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "docs");
    assert_eq!(
        decoded.fields,
        vec![("body".to_string(), "hello world".to_string())]
    );
    assert_eq!(
        decoded.doc_id,
        crate::engine::document::store::StorageKey::for_surrogate(Surrogate::new(7)).to_string()
    );
}

#[test]
fn fts_delete_doc_appends_and_decodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Text(TextOp::FtsDeleteDoc {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        surrogate: Some(Surrogate::new(7)),
        provenance: None,
    });

    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "FtsDeleteDoc must produce a durable LSN"
    );

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::FtsDelete);
    let decoded =
        nodedb_wal::record::FtsDeletePayload::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "docs");
    assert_eq!(
        decoded.doc_id,
        Some(
            crate::engine::document::store::StorageKey::for_surrogate(Surrogate::new(7))
                .to_string()
        )
    );
}

#[test]
fn spatial_insert_appends_and_decodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Spatial(SpatialOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Surrogate::new(9),
        geometry: SridGeometry::wgs84(Geometry::point(10.0, 20.0)),
        provenance: None,
    });

    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "SpatialOp::Insert must produce a durable LSN"
    );

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::SpatialPut);
    let decoded =
        nodedb_wal::record::SpatialPutPayload::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "places");
    assert_eq!(decoded.field, "loc");
    let geometry: SridGeometry =
        zerompk::from_msgpack(&decoded.geometry_bytes).expect("decode geometry");
    assert_eq!(geometry, SridGeometry::wgs84(Geometry::point(10.0, 20.0)));
}

#[test]
fn spatial_delete_appends_and_decodes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Spatial(SpatialOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "places"),
        field: "loc".to_string(),
        surrogate: Some(Surrogate::new(9)),
        provenance: None,
    });

    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "SpatialOp::Delete must produce a durable LSN"
    );

    let record = last_record_of_type(&wal, nodedb_wal::record::RecordType::SpatialDelete);
    let decoded =
        nodedb_wal::record::SpatialDeletePayload::from_bytes(&record.payload).expect("decode");
    assert_eq!(decoded.collection, "places");
    assert_eq!(decoded.field, "loc");
}

/// Whether the on-disk WAL segments hold a `VectorIndexDrop` record.
/// Reads the files, never the writer's buffer, so this is exactly what a
/// restart will replay.
fn drop_record_on_disk(wal: &WalManager) -> bool {
    wal.replay().expect("read wal").iter().any(|r| {
        nodedb_wal::record::RecordType::from_raw(r.logical_record_type())
            == Some(nodedb_wal::record::RecordType::VectorIndexDrop)
    })
}

/// `DROP INDEX` on a vector index is not durable until its WAL record is
/// fsynced: the records it cancels were already synced by the writes that
/// acked them, so a buffered-only drop is lost and replay resurrects it.
#[tokio::test]
async fn vector_index_drop_reaches_disk_only_after_the_durability_barrier() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());

    // Stand in for the writes the drop cancels: appended, then fsynced by
    // their own acknowledgement, so the segment already holds records.
    let created = PhysicalPlan::Spatial(SpatialOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        field: "loc".to_string(),
        surrogate: Surrogate::new(1),
        geometry: SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
        provenance: None,
    });
    wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &created,
    )
    .expect("append");
    wal.sync().expect("sync wal");

    let plan = PhysicalPlan::Vector(nodedb_physical::physical_plan::VectorOp::DropIndex {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        field_name: "emb".to_string(),
    });

    let lsn = wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append")
    .lsn
    .expect("VectorOp::DropIndex must mint a WAL record");

    assert!(
        !drop_record_on_disk(&wal),
        "an appended drop record is buffered only; nothing is on disk yet"
    );
    assert!(wal.durable_through() < lsn.as_u64());

    wal.wait_durable(lsn).await.expect("group-commit fsync");

    assert!(wal.durable_through() >= lsn.as_u64());
    assert!(
        drop_record_on_disk(&wal),
        "after the barrier the drop record must be replayable from disk"
    );
}
