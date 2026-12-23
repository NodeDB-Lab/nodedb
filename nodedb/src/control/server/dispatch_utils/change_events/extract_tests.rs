use super::*;
use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::ClusterArrayOp;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, GraphOp, KvOp};
use nodedb_types::{
    DatabaseId, QualifiedCollection, Surrogate, VectorQuantization, VectorStorageDtype,
};

// Guards `Columnar`/`Array`/`Vector(DirectUpsert)` against a blanket `_ => None`.

#[test]
fn transaction_batch_emits_each_subplan_change_event() {
    let plan = PhysicalPlan::Meta(MetaOp::TransactionBatch {
        plans: vec![
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
                document_id: "u1".into(),
                value: Vec::new(),
                surrogate: Surrogate::new(1),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
            PhysicalPlan::Document(DocumentOp::PointDelete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
                document_id: "u2".into(),
                surrogate: Some(Surrogate::new(2)),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                resolved_sum_targets: Vec::new(),
            }),
        ],
        txn_id: None,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![
            (
                "users".into(),
                RowIdentity::from_user_key("u1"),
                ChangeOperation::Insert
            ),
            (
                "users".into(),
                RowIdentity::from_user_key("u2"),
                ChangeOperation::Delete
            ),
        ]
    );
}

#[test]
fn columnar_insert_emits_change_event() {
    let plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: Vec::new(),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("metrics".to_string(), every_row(), ChangeOperation::Insert)]
    );
}

#[test]
fn columnar_delete_emits_change_event() {
    let plan = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("metrics".to_string(), every_row(), ChangeOperation::Delete)]
    );
}

/// Outside the default database a change names its array qualified, which
/// is the form the publish path resolves.
#[test]
fn an_array_change_in_a_named_database_resolves_to_its_database() {
    let database = DatabaseId::new(7);
    let array_id = ArrayId::in_database(TenantId::new(1), database, "genome");
    let put = PhysicalPlan::Array(ArrayOp::Put {
        array_id: array_id.clone(),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    let meta = extract_write_metadata(&put, TenantId::new(1));
    assert_eq!(meta[0].0, "7/genome");
    assert_eq!(
        nodedb_types::CollectionKey::from_qualified_str(database, &meta[0].0)
            .expect("the publish path resolves it")
            .name(),
        "genome"
    );
    assert_eq!(array_change_name(&array_id), "7/genome");
}

#[test]
fn array_put_emits_change_event() {
    let plan = PhysicalPlan::Array(ArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("genome".to_string(), every_row(), ChangeOperation::Insert)]
    );
}

#[test]
fn array_delete_emits_change_event() {
    let plan = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("genome".to_string(), every_row(), ChangeOperation::Delete)]
    );
}

#[test]
fn cluster_array_put_emits_change_event() {
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        array_id_msgpack: Vec::new(),
        cells: Vec::new(),
        wal_lsn: 7,
        prefix_bits: 8,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("genome".to_string(), every_row(), ChangeOperation::Insert)]
    );
}

#[test]
fn cluster_array_delete_emits_change_event() {
    let plan = PhysicalPlan::ClusterArray(ClusterArrayOp::Delete {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        array_id_msgpack: Vec::new(),
        coords: Vec::new(),
        wal_lsn: 7,
        prefix_bits: 8,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![("genome".to_string(), every_row(), ChangeOperation::Delete)]
    );
}

#[test]
fn cluster_array_slice_and_agg_emit_no_change_event() {
    let slice = PhysicalPlan::ClusterArray(ClusterArrayOp::Slice {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        slice_msgpack: Vec::new(),
        attr_projection: Vec::new(),
        limit: None,
        slice_tile_keys: Vec::new(),
        prefix_bits: 8,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert!(extract_write_metadata(&slice, TenantId::new(1)).is_empty());

    let agg = PhysicalPlan::ClusterArray(ClusterArrayOp::Agg {
        array_id: ArrayId::new(TenantId::new(1), "genome"),
        attr_idx: 0,
        reducer_msgpack: Vec::new(),
        group_by_dim: -1,
        slice_tile_keys: Vec::new(),
        prefix_bits: 8,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert!(extract_write_metadata(&agg, TenantId::new(1)).is_empty());
}

// Implicit edges mirror into a separate `GraphOp::EdgePut`; the underlying
// `DocumentOp` already published the event — emitting here will double-publish.
#[test]
fn graph_edge_put_emits_no_change_event() {
    let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "follows"),
        src_id: "alice".into(),
        label: "FOLLOWS".into(),
        dst_id: "bob".into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert!(meta.is_empty());
}

#[test]
fn vector_direct_upsert_emits_change_event() {
    let plan = PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
        field: "emb".into(),
        surrogate: Surrogate::new(42),
        pk_bytes: Vec::new(),
        vector: vec![0.0, 1.0],
        payload: Vec::new(),
        quantization: VectorQuantization::default(),
        storage_dtype: VectorStorageDtype::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    // The row id is the client identity of the row, the decimal
    // surrogate, so a consumer can address the row the event describes.
    assert_eq!(
        meta,
        vec![(
            "embeddings".to_string(),
            RowIdentity::from_user_key("42"),
            ChangeOperation::Insert
        )]
    );
}

// Non-`DirectUpsert` Vector ops stay silent — the Document write already published it.
#[test]
fn vector_secondary_index_insert_emits_no_change_event() {
    let plan = PhysicalPlan::Vector(VectorOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        vector_id: 7,
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert!(meta.is_empty());
}

#[test]
fn document_point_insert_emits_change_event() {
    let plan = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        document_id: "u1".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![(
            "users".to_string(),
            RowIdentity::from_user_key("u1"),
            ChangeOperation::Insert
        )]
    );
}

#[test]
fn kv_transfer_item_emits_two_change_events_across_collections() {
    let plan = PhysicalPlan::Kv(KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory_a"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory_b"),
        item_key: b"sword".to_vec(),
        dest_key: b"sword".to_vec(),
        surrogate: Surrogate::new(9),
        source_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        dest_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    let meta = extract_write_metadata(&plan, TenantId::new(1));
    assert_eq!(
        meta,
        vec![
            (
                "inventory_a".to_string(),
                RowIdentity::from_user_key("sword"),
                ChangeOperation::Delete
            ),
            (
                "inventory_b".to_string(),
                RowIdentity::from_user_key("sword"),
                ChangeOperation::Insert
            ),
        ]
    );
}
