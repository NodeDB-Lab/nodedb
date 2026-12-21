use super::*;

/// A millisecond cut reads at the last ordinal of its millisecond, and a
/// pinned cut at its ordinal.
#[test]
fn a_cut_reads_at_its_ordinal() {
    let DocScanMode::AsOf {
        system_as_of,
        valid_at_ms,
        merge_overlay,
    } = doc_scan_mode(&SystemTimeScope::AsOf(42), None)
    else {
        panic!("an AS OF scan reads a temporal slice");
    };
    assert_eq!(system_as_of, Some(nodedb_types::ms_to_ordinal_upper(42)));
    assert_eq!(valid_at_ms, None);
    assert!(!merge_overlay);
    let pinned = SystemTimeScope::Pinned {
        ordinal: 42_000_000_007,
        cut_marker: 0,
    };
    let DocScanMode::AsOf { system_as_of, .. } = doc_scan_mode(&pinned, None) else {
        panic!("a pinned scan reads a temporal slice");
    };
    assert_eq!(system_as_of, Some(42_000_000_007));
    assert!(matches!(
        doc_scan_mode(&SystemTimeScope::Current, None),
        DocScanMode::Current
    ));
}

/// A transaction snapshot scan reads at its ordinal and merges the
/// transaction's staged writes. A pinned scan never merges them.
#[test]
fn a_txn_snapshot_scan_reads_at_its_ordinal_and_merges_staged_writes() {
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42_000_000_009,
        cut_marker: 3,
    };
    let mode = doc_scan_mode(&snapshot, None);
    assert!(mode.merges_txn_overlay());
    let DocScanMode::AsOf { system_as_of, .. } = mode else {
        panic!("a snapshot scan reads at an ordinal");
    };
    assert_eq!(system_as_of, Some(42_000_000_009));
    let pinned = SystemTimeScope::Pinned {
        ordinal: 42_000_000_009,
        cut_marker: 3,
    };
    assert!(!doc_scan_mode(&pinned, None).merges_txn_overlay());
    assert!(doc_scan_mode(&SystemTimeScope::Current, None).merges_txn_overlay());
    assert!(doc_scan_mode(&snapshot, Some(5)).merges_txn_overlay());
    assert!(doc_scan_mode(&SystemTimeScope::Current, Some(5)).merges_txn_overlay());
    assert_eq!(point_cut(&snapshot), Some(Some(42_000_000_009)));
    assert!(merges_overlay(&snapshot));
    assert!(!merges_overlay(&pinned));
}

#[test]
fn a_single_cut_read_refuses_every_version() {
    assert_eq!(point_cut(&SystemTimeScope::Current), Some(None));
    assert_eq!(
        point_cut(&SystemTimeScope::Pinned {
            ordinal: 5,
            cut_marker: 1
        }),
        Some(Some(5))
    );
    assert_eq!(point_cut(&SystemTimeScope::AllVersions), None);
}

#[test]
fn document_write_engines_resolves_mode_and_fts_only_when_indexed() {
    use crate::data::executor::core_loop::tests::{declare_text_fields, make_core_with_dir};
    use crate::engine::document::store::CollectionConfig;
    use nodedb_physical::physical_plan::{DocumentOp, StorageMode};
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let tid = 1u64;
    let strict_schema = StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64),
        ColumnDef::nullable("title", ColumnType::String),
    ])
    .expect("schema");
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(tid),
            "strict_plain".into(),
        ),
        CollectionConfig::new("strict_plain").with_storage_mode(StorageMode::Strict {
            schema: strict_schema.clone(),
        }),
    );
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(tid), "strict_fts".into()),
        CollectionConfig::new("strict_fts").with_storage_mode(StorageMode::Strict {
            schema: strict_schema,
        }),
    );
    declare_text_fields(&mut core, tid, "strict_fts", &["title"]);

    let put_in = |name: &str| DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, name),
        document_id: "k1".into(),
        value: vec![0x80],
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    };

    assert_eq!(
        document_write_engines(&core, 0, tid, &put_in("loose_plain")),
        vec![EngineId::DocumentSchemaless]
    );
    assert_eq!(
        document_write_engines(&core, 0, tid, &put_in("strict_plain")),
        vec![EngineId::DocumentStrict]
    );
    assert_eq!(
        document_write_engines(&core, 0, tid, &put_in("strict_fts")),
        vec![EngineId::DocumentStrict, EngineId::Fts]
    );
}

#[test]
fn non_growing_document_ops_are_exempt_from_pressure_but_track_history_changes() {
    use nodedb_physical::physical_plan::{DocIndexFence, DocIndexOwner, DocumentOp};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "orders");
    let delete_op = DocumentOp::PointDelete {
        collection: coll.clone(),
        document_id: "d1".into(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    };
    let bulk_delete = DocumentOp::BulkDelete {
        collection: coll.clone(),
        filters: Vec::new(),
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: Default::default(),
        limit: None,
    };
    let resolved_delete_only = DocumentOp::ResolvedWrite {
        mutations: vec![DocumentResolvedMutation::Delete {
            collection: coll.clone(),
            document_id: "d1".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            precondition: None,
            precondition_valid_time: None,
            resolved_sum_targets: Vec::new(),
        }],
        response_payload: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let truncate_op = DocumentOp::Truncate {
        collection: coll.clone(),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    };
    let drop_index = DocumentOp::DropIndex {
        collection: coll.clone(),
        field: "a".into(),
        owner: DocIndexOwner::Named("idx".into()),
        fence: DocIndexFence::default(),
    };
    let register_op = DocumentOp::Register {
        collection: coll,
        indexes: Vec::new(),
        crdt_enabled: false,
        storage_mode: nodedb_physical::physical_plan::StorageMode::Schemaless,
        enforcement: Default::default(),
        bitemporal: false,
        conflict_policy: None,
        timeseries: None,
        vector_primary: None,
        vector_fields: Vec::new(),
        declared_columns: Vec::new(),
        declared_key: None,
        text_fields: Default::default(),
        incarnation: Default::default(),
        digest: 0,
        added_columns: Vec::new(),
        pending: None,
    };

    for op in [
        &delete_op,
        &bulk_delete,
        &resolved_delete_only,
        &truncate_op,
        &drop_index,
    ] {
        assert!(!is_document_write(op), "{op:?} must be exempt");
        assert!(
            changes_document_history(op),
            "{op:?} must still recharge history"
        );
    }
    assert!(!is_document_write(&register_op));
    assert!(!changes_document_history(&register_op));
}
