use super::*;
use nodedb_physical::physical_plan::{UpdateValue, VectorWriteTargets};
use nodedb_types::{DatabaseId, QualifiedCollection};

#[test]
fn extract_affected_count_reads_msgpack_payload() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "inserted": 3 })).unwrap();
    assert_eq!(extract_affected_count(&payload), Some(3));
}

#[test]
fn extract_kv_conflict_op_reads_op_field() {
    let payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1, "op": "update"})).unwrap();
    assert_eq!(extract_kv_conflict_op(&payload).as_deref(), Some("update"));
}

#[test]
fn extract_kv_conflict_op_none_when_absent() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1})).unwrap();
    assert_eq!(extract_kv_conflict_op(&payload), None);
}

#[test]
fn extract_rejected_count_reads_a_staged_ingest_answer() {
    let payload =
        nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1, "rejected": 2})).unwrap();
    assert_eq!(extract_affected_count(&payload), Some(1));
    assert_eq!(extract_rejected_count(&payload), 2);
    let bare = nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1})).unwrap();
    assert_eq!(extract_rejected_count(&bare), 0);
}

fn kv_plan(op: KvOp) -> PhysicalPlan {
    PhysicalPlan::Kv(op)
}

#[test]
fn returning_document_writes_are_stageable_and_tagged_by_command() {
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningSpec};
    let ret = || {
        Some(ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: None,
        })
    };

    // RETURNING doesn't force the buffer path: these stage and render an affected-count tag.
    let point_update = PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        updates: Vec::new(),
        returning: ret(),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    });
    assert!(is_point_write(&point_update));
    assert!(is_stageable_write(&point_update));
    assert_eq!(
        stageable_write_shape(&point_update)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Update
    );

    let point_delete = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        document_id: "d".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        returning: ret(),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    });
    assert!(is_stageable_write(&point_delete));
    assert_eq!(
        stageable_write_shape(&point_delete)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Delete
    );

    let bulk_update = PhysicalPlan::Document(DocumentOp::BulkUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        updates: Vec::new(),
        returning: ret(),
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_time: Default::default(),
    });
    assert!(is_stageable_write(&bulk_update));
    assert_eq!(
        stageable_write_shape(&bulk_update)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Update
    );

    let bulk_delete = PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        returning: ret(),
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    });
    assert!(is_stageable_write(&bulk_delete));
    assert_eq!(
        stageable_write_shape(&bulk_delete)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Delete
    );
    assert!(stages_returning(&bulk_update));
    assert!(stages_returning(&bulk_delete));

    let col_update = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        updates: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: ret(),
        rls_filters: Vec::new(),
        assigns_key: false,
    });
    assert!(is_stageable_write(&col_update));
    assert!(stages_returning(&col_update));

    let col_delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: ret(),
        rls_filters: Vec::new(),
        limit: None,
    });
    assert!(is_stageable_write(&col_delete));
    assert!(stages_returning(&col_delete));
}

#[test]
fn is_stageable_write_accepts_the_kv_atomics_and_batch_put() {
    assert!(is_stageable_write(&kv_plan(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        delta: 1,
        ttl_ms: 0,
        ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    })));
    assert!(is_stageable_write(&kv_plan(KvOp::IncrFloat {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        delta: "1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    })));
    assert!(is_stageable_write(&kv_plan(KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        expected: vec![],
        new_value: b"v".to_vec(),
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })));
    assert!(is_stageable_write(&kv_plan(KvOp::GetSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        new_value: b"v".to_vec(),
        surrogate: nodedb_types::Surrogate::new(1),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })));
    assert!(is_stageable_write(&kv_plan(KvOp::BatchPut {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        entries: vec![(b"k".to_vec(), b"v".to_vec())],
        entry_ttls_ms: vec![0],
        intent: KvBatchIntent::Put,
        surrogates: vec![nodedb_types::Surrogate::new(1)],
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })));
}

#[test]
fn kv_write_shape_atomics_forward_raw_payload() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "value": 5 })).unwrap();
    for op in [
        KvOp::Incr {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            key: b"k".to_vec(),
            delta: 1,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        },
        KvOp::IncrFloat {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            key: b"k".to_vec(),
            delta: "1".into(),
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        },
        KvOp::Cas {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            key: b"k".to_vec(),
            expected: vec![],
            new_value: b"v".to_vec(),
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        },
        KvOp::GetSet {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            key: b"k".to_vec(),
            new_value: b"v".to_vec(),
            surrogate: nodedb_types::Surrogate::new(1),
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        },
    ] {
        assert_eq!(
            kv_write_shape(&op).expect("stageable").tag_kind(&payload),
            StagedTagKind::RawPayload,
            "{op:?} must classify as RawPayload"
        );
    }
}

#[test]
fn staged_kv_put_is_the_upsert_tag() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": 1 })).unwrap();
    let op = KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    assert_eq!(
        kv_write_shape(&op).expect("stageable").tag_kind(&payload),
        StagedTagKind::Upsert
    );
}

#[test]
fn kv_write_shape_batch_put_is_insert() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({ "inserted": 2 })).unwrap();
    let batch = |intent| KvOp::BatchPut {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        entries: vec![(b"k".to_vec(), b"v".to_vec())],
        entry_ttls_ms: vec![0],
        intent,
        surrogates: vec![nodedb_types::Surrogate::new(1)],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    };
    for intent in [
        KvBatchIntent::Put,
        KvBatchIntent::Insert,
        KvBatchIntent::InsertIfAbsent,
    ] {
        assert_eq!(
            kv_write_shape(&batch(intent))
                .expect("stageable")
                .tag_kind(&payload),
            StagedTagKind::Insert
        );
    }
    assert_eq!(
        kv_write_shape(&batch(KvBatchIntent::UpdateIfPresent))
            .expect("stageable")
            .tag_kind(&payload),
        StagedTagKind::Update
    );
    // A multi-row SQL `UPSERT` tags like the single-row `Put`.
    assert_eq!(
        kv_write_shape(&batch(KvBatchIntent::Upsert))
            .expect("stageable")
            .tag_kind(&payload),
        StagedTagKind::Upsert
    );
}

#[test]
fn array_put_and_delete_are_stageable_and_tagged() {
    use nodedb_array::types::ArrayId;
    use nodedb_types::TenantId;
    let put = PhysicalPlan::Array(ArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "a"),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    assert!(is_stageable_write(&put));
    assert!(!is_point_write(&put));
    assert_eq!(
        stageable_write_shape(&put)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Insert
    );

    let delete = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: ArrayId::new(TenantId::new(1), "a"),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    assert!(is_stageable_write(&delete));
    assert_eq!(
        stageable_write_shape(&delete)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Delete
    );

    let slice = PhysicalPlan::Array(ArrayOp::Slice {
        array_id: ArrayId::new(TenantId::new(1), "a"),
        slice_msgpack: Vec::new(),
        attr_projection: Vec::new(),
        limit: None,
        cell_filter: None,
        shard_bucket: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    assert!(!is_stageable_write(&slice));
}

fn direct_upsert(on_conflict_updates: Vec<(String, UpdateValue)>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"r1".to_vec(),
        vector: vec![1.0, 0.0],
        payload: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })
}

#[test]
fn vector_primary_direct_writes_are_stageable_and_tagged() {
    let insert = PhysicalPlan::Vector(VectorOp::DirectInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"r1".to_vec(),
        vector: vec![1.0, 0.0],
        payload: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_stageable_write(&insert));
    assert!(!is_point_write(&insert));
    assert_eq!(
        stageable_write_shape(&insert)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Insert
    );

    let if_absent = PhysicalPlan::Vector(VectorOp::DirectInsertIfAbsent {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: b"r1".to_vec(),
        vector: vec![1.0, 0.0],
        payload: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_stageable_write(&if_absent));
    assert_eq!(
        stageable_write_shape(&if_absent)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Insert
    );

    let upsert = direct_upsert(Vec::new());
    assert!(is_stageable_write(&upsert));
    assert_eq!(
        stageable_write_shape(&upsert)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Upsert
    );

    let patched = direct_upsert(vec![("owner".into(), UpdateValue::Literal(vec![0xc0]))]);
    let updated =
        nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1, "op": "update"})).unwrap();
    assert_eq!(
        stageable_write_shape(&patched)
            .expect("stageable")
            .tag_kind(&updated),
        StagedTagKind::KvUpsert { updated: true }
    );
    let inserted =
        nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1, "op": "insert"})).unwrap();
    assert_eq!(
        stageable_write_shape(&patched)
            .expect("stageable")
            .tag_kind(&inserted),
        StagedTagKind::KvUpsert { updated: false }
    );

    let delete = PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        targets: VectorWriteTargets::Surrogates(Vec::new()),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_stageable_write(&delete));
    assert_eq!(
        stageable_write_shape(&delete)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Delete
    );

    let update = PhysicalPlan::Vector(VectorOp::DirectUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        targets: VectorWriteTargets::Predicate(Vec::new()),
        new_vector: None,
        payload_patch: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(is_stageable_write(&update));
    assert_eq!(
        stageable_write_shape(&update)
            .expect("stageable")
            .tag_kind(&[]),
        StagedTagKind::Update
    );

    let search = PhysicalPlan::Vector(VectorOp::MultiSearch {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        query_vector: Vec::new(),
        top_k: 1,
        ef_search: 0,
        filter_bitmap: None,
        rls_filters: Vec::new(),
        filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(!is_stageable_write(&search));
}

#[test]
fn is_stageable_write_accepts_expire_and_persist() {
    assert!(is_stageable_write(&kv_plan(KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        ttl_ms: 1_000,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })));
    assert!(is_stageable_write(&kv_plan(KvOp::Persist {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })));
}

#[test]
fn kv_write_shape_expire_and_persist_are_update() {
    let payload = nodedb_types::json_to_msgpack(&serde_json::json!({})).unwrap();
    let expire = KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        ttl_ms: 1_000,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    };
    let persist = KvOp::Persist {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    };
    assert_eq!(
        kv_write_shape(&expire)
            .expect("stageable")
            .tag_kind(&payload),
        StagedTagKind::Update
    );
    assert_eq!(
        kv_write_shape(&persist)
            .expect("stageable")
            .tag_kind(&payload),
        StagedTagKind::Update
    );
}

#[test]
fn kv_write_shape_predicate_update_and_delete_stage_as_update_and_delete() {
    let update = KvOp::PredicateUpdate {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    };
    let delete = KvOp::PredicateDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    };
    assert_eq!(kv_write_shape(&update), Some(StagedWriteShape::Update));
    assert_eq!(kv_write_shape(&delete), Some(StagedWriteShape::Delete));
    assert!(is_stageable_write(&kv_plan(update)));
    assert!(is_stageable_write(&kv_plan(delete)));
}

#[test]
fn stageable_write_shape_is_none_for_a_read_plan() {
    let get = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(!is_stageable_write(&get));
    assert_eq!(stageable_write_shape(&get), None);
}

#[test]
fn a_balance_move_stages_as_an_update() {
    let plan = PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "a1".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        column: "balance".into(),
        delta: "5".into(),
        join_column: "id".into(),
        join_value: "a1".into(),
        declared_primary_key: None,
    });
    assert!(is_stageable_write(&plan));
    assert_eq!(stageable_write_shape(&plan), Some(StagedWriteShape::Update));
    assert!(!is_point_write(&plan));
}

#[test]
fn document_truncate_stages_as_truncate_with_a_bare_tag() {
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert!(is_stageable_write(&plan));
    assert_eq!(
        stageable_write_shape(&plan),
        Some(StagedWriteShape::Truncate)
    );
    assert_eq!(
        StagedWriteShape::Truncate.tag_kind(&[]),
        StagedTagKind::Truncate
    );
}

#[test]
fn kv_truncate_stages_as_truncate_with_a_bare_tag() {
    let plan = kv_plan(KvOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        restart_identity: false,
    });
    assert!(is_stageable_write(&plan));
    assert_eq!(
        stageable_write_shape(&plan),
        Some(StagedWriteShape::Truncate)
    );
    assert_eq!(
        StagedWriteShape::Truncate.tag_kind(&[]),
        StagedTagKind::Truncate
    );
}

#[test]
fn columnar_family_truncate_stages_as_truncate() {
    let plans = [
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "ts"),
            restart_identity: true,
        }),
    ];
    for plan in &plans {
        assert!(is_stageable_write(plan), "{plan:?}");
        assert_eq!(
            stageable_write_shape(plan),
            Some(StagedWriteShape::Truncate),
            "{plan:?}"
        );
    }
}

#[test]
fn vector_truncate_stages_as_truncate_with_a_bare_tag() {
    let plan = PhysicalPlan::Vector(VectorOp::DirectTruncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "v"),
        field: "vec".into(),
        restart_identity: false,
    });
    assert!(is_stageable_write(&plan));
    assert_eq!(
        stageable_write_shape(&plan),
        Some(StagedWriteShape::Truncate)
    );
}

#[test]
fn vector_primary_direct_upsert_with_patch_is_conflict_upsert() {
    let patched = direct_upsert(vec![("owner".into(), UpdateValue::Literal(vec![0xc0]))]);
    assert_eq!(
        stageable_write_shape(&patched),
        Some(StagedWriteShape::ConflictUpsert)
    );
}

fn crdt_doc_upsert(verb: CrdtWriteVerb) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "a".into(),
        fields: nodedb_physical::physical_plan::encode_fields_body(
            &std::collections::HashMap::from([(
                "title".to_string(),
                nodedb_types::Value::String("t".into()),
            )]),
        )
        .expect("fields body encodes"),
        surrogate: nodedb_types::Surrogate(7),
        partial: verb == CrdtWriteVerb::Update,
        verb,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

#[test]
fn crdt_doc_upsert_stages_under_its_verb() {
    for (verb, shape) in [
        (CrdtWriteVerb::Insert, StagedWriteShape::Insert),
        (CrdtWriteVerb::Upsert, StagedWriteShape::Upsert),
        (CrdtWriteVerb::Update, StagedWriteShape::Update),
    ] {
        let plan = crdt_doc_upsert(verb);
        assert!(is_stageable_write(&plan), "{verb:?} must stage");
        assert_eq!(stageable_write_shape(&plan), Some(shape), "{verb:?}");
    }
}

#[test]
fn crdt_doc_delete_stages_as_delete() {
    let plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "a".into(),
        surrogate: Some(nodedb_types::Surrogate(7)),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_stageable_write(&plan));
    assert_eq!(stageable_write_shape(&plan), Some(StagedWriteShape::Delete));

    let batch = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        targets: vec![nodedb_physical::physical_plan::CrdtDeleteTarget {
            document_id: "a".into(),
            surrogate: Some(nodedb_types::Surrogate(7)),
        }],
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_stageable_write(&batch));
    assert_eq!(
        stageable_write_shape(&batch),
        Some(StagedWriteShape::Delete)
    );
}

#[test]
fn crdt_read_is_not_stageable() {
    let plan = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "a".into(),
    });
    assert!(!is_stageable_write(&plan));
    assert_eq!(stageable_write_shape(&plan), None);
}

#[test]
fn unkeyed_dml_records_predicate_read_before_stage() {
    use nodedb_types::geometry::{Geometry, Srid, SridGeometry};

    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "c");
    let rls_write_check = nodedb_types::RlsWriteCheck::NoPolicyApplies;
    for intent in [
        ColumnarInsertIntent::Insert,
        ColumnarInsertIntent::InsertIfAbsent,
        ColumnarInsertIntent::Put,
        ColumnarInsertIntent::InsertUnique,
    ] {
        let plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: coll.clone(),
            payload: Vec::new(),
            format: "msgpack".into(),
            intent,
            on_conflict_updates: Vec::new(),
            surrogates: Vec::new(),
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: rls_write_check.clone(),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(
            records_predicate_read_before_stage(&plan),
            "{intent:?} must record predicate read"
        );
    }

    let restore = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: coll.clone(),
        payload: Vec::new(),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Restore,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: rls_write_check.clone(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(!records_predicate_read_before_stage(&restore));

    for plan in [
        PhysicalPlan::Columnar(ColumnarOp::Update {
            collection: coll.clone(),
            filters: Vec::new(),
            updates: Vec::new(),
            system_from: None,
            rls_write_check: rls_write_check.clone(),
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
            assigns_key: false,
        }),
        PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection: coll.clone(),
            filters: Vec::new(),
            system_from: None,
            rls_write_check: rls_write_check.clone(),
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
            limit: None,
        }),
        PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
            collection: coll.clone(),
            rows: Vec::new(),
            expected_versions: Vec::new(),
            system_from: None,
            rls_write_check: rls_write_check.clone(),
            returning: None,
            rls_filters: Vec::new(),
            new_surrogates: Vec::new(),
        }),
        PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            collection: coll.clone(),
            pks: Vec::new(),
            expected_versions: Vec::new(),
            system_from: None,
            rls_write_check: rls_write_check.clone(),
            provenance: None,
            returning: None,
            rls_filters: Vec::new(),
        }),
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: coll.clone(),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        kv_plan(KvOp::PredicateUpdate {
            collection: coll.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            filters: Vec::new(),
            updates: Vec::new(),
            rls_write_check: rls_write_check.clone(),
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        kv_plan(KvOp::PredicateDelete {
            collection: coll.clone(),
            filters: Vec::new(),
            rls_write_check: rls_write_check.clone(),
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        }),
        PhysicalPlan::Spatial(SpatialOp::Delete {
            collection: coll.clone(),
            field: "geom".into(),
            surrogate: None,
            provenance: None,
        }),
    ] {
        assert!(
            records_predicate_read_before_stage(&plan),
            "{plan:?} must record predicate read"
        );
    }

    let keyed_spatial_insert = PhysicalPlan::Spatial(SpatialOp::Insert {
        collection: coll.clone(),
        field: "geom".into(),
        surrogate: nodedb_types::Surrogate::new(1),
        geometry: SridGeometry::new(Srid::WGS84, Geometry::point(1.0, 2.0)),
        provenance: None,
    });
    assert!(!records_predicate_read_before_stage(&keyed_spatial_insert));

    let keyed_kv_put = kv_plan(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: coll,
        key: b"k".to_vec(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(!records_predicate_read_before_stage(&keyed_kv_put));
}
