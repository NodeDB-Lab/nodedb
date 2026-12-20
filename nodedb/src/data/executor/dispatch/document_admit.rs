// SPDX-License-Identifier: BUSL-1.1

//! Pre-dispatch decisions about a document operation: whether it mutates (and
//! therefore has to clear the memory-pressure gate), which memory engines it
//! loads, and which temporal slice a scan reads.

use nodedb_mem::EngineId;
use nodedb_physical::physical_plan::{DocumentOp, DocumentResolvedMutation};
use nodedb_types::SystemTimeScope;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::document::read::DocScanMode;

fn push_collection_engines(
    core: &CoreLoop,
    db: u64,
    tid: u64,
    collection: &str,
    out: &mut Vec<EngineId>,
) {
    let doc_engine = core.document_engine_for(db, tid, collection);
    if !out.contains(&doc_engine) {
        out.push(doc_engine);
    }
    if core
        .doc_config(db, tid, collection)
        .is_some_and(|cfg| !cfg.text_fields.is_empty())
        && !out.contains(&EngineId::Fts)
    {
        out.push(EngineId::Fts);
    }
}

pub(in crate::data::executor) fn document_collection_engines(
    core: &CoreLoop,
    db: u64,
    tid: u64,
    collection: &str,
) -> Vec<EngineId> {
    let mut engines = Vec::with_capacity(2);
    push_collection_engines(core, db, tid, collection, &mut engines);
    engines
}

/// Resolve the memory engine budgets that a growing document write loads:
/// `DocumentStrict` vs `DocumentSchemaless` per target collection, plus `Fts`
/// only when the target collection maintains full-text index fields.
pub(in crate::data::executor) fn document_write_engines(
    core: &CoreLoop,
    db: u64,
    tid: u64,
    op: &DocumentOp,
) -> Vec<EngineId> {
    let mut engines = Vec::with_capacity(3);
    match op {
        DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. }
        | DocumentOp::BackfillIndex { collection, .. }
        | DocumentOp::ApplyBalanceDelta { collection, .. } => {
            push_collection_engines(core, db, tid, collection.as_str(), &mut engines);
        }
        DocumentOp::UpdateFromJoin {
            target_collection, ..
        }
        | DocumentOp::Merge {
            target_collection, ..
        }
        | DocumentOp::InsertSelect {
            target_collection, ..
        } => {
            push_collection_engines(core, db, tid, target_collection.as_str(), &mut engines);
        }
        DocumentOp::ResolvedWrite { mutations, .. } => {
            for mutation in mutations {
                if let DocumentResolvedMutation::Put { collection, .. } = mutation {
                    push_collection_engines(core, db, tid, collection.as_str(), &mut engines);
                }
            }
        }
        _ => {}
    }
    engines
}

/// Whether the op performs a memory-growing mutation subject to write backpressure.
///
/// Deletes (`PointDelete`, `BulkDelete`, delete-only `ResolvedWrite`) are exempt
/// so callers can reclaim space when an engine reaches `Emergency` pressure.
pub(in crate::data::executor) fn is_document_write(op: &DocumentOp) -> bool {
    match op {
        DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => true,
        DocumentOp::ResolvedWrite { mutations, .. } => mutations
            .iter()
            .any(|m| matches!(m, DocumentResolvedMutation::Put { .. })),
        DocumentOp::PointDelete { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolveWrite(_) => false,
    }
}

/// Whether the op adds or removes stored document versions or index entry
/// versions: every write, plus `DELETE`, `TRUNCATE` (tombstones), and
/// `DROP INDEX` (removes the field's entries).
pub(super) fn changes_document_history(op: &DocumentOp) -> bool {
    is_document_write(op)
        || matches!(
            op,
            DocumentOp::PointDelete { .. }
                | DocumentOp::BulkDelete { .. }
                | DocumentOp::ResolvedWrite { .. }
                | DocumentOp::Truncate { .. }
                | DocumentOp::DropIndex { .. }
        )
}

/// Resolve a scan's temporal slice.
///
/// The slice differs ONLY in the fetch stage; sort, computed columns, window
/// functions and DISTINCT are applied by the same downstream pipeline for every
/// mode. A system-time cut reads at the scope's ordinal, the domain version
/// keys hold.
pub(super) fn doc_scan_mode(
    system_time: &SystemTimeScope,
    valid_at_ms: Option<i64>,
) -> DocScanMode {
    if system_time.is_all_versions() {
        DocScanMode::AllVersions { valid_at_ms }
    } else if system_time.is_temporal() || valid_at_ms.is_some() {
        DocScanMode::AsOf {
            system_as_of: system_time.as_of_ordinal(),
            valid_at_ms,
            merge_overlay: merges_overlay(system_time),
        }
    } else {
        DocScanMode::Current
    }
}

/// True when a read at `system_time` folds the reading transaction's
/// staged writes on top of the versions it selects: a current read or a
/// transaction snapshot read. A valid-time read merges each staged row by
/// its staged interval.
pub(super) fn merges_overlay(system_time: &SystemTimeScope) -> bool {
    system_time.merges_txn_overlay()
}

/// The error a single-cut read answers `AS OF SYSTEM TIME NULL` with.
/// `reads` names the read kind, plural.
pub(super) fn all_versions_refused(reads: &str) -> crate::bridge::envelope::ErrorCode {
    crate::bridge::envelope::ErrorCode::Unsupported {
        detail: format!(
            "AS OF SYSTEM TIME NULL (all-versions) is not supported on {reads}; use a table scan"
        ),
    }
}

/// The ordinal a single-cut read reads at: `Some(None)` for the current
/// state, `Some(Some(ordinal))` for a point-in-time scope, and `None` for
/// `AllVersions`, which a single-cut read cannot answer.
pub(super) fn point_cut(system_time: &SystemTimeScope) -> Option<Option<i64>> {
    match system_time {
        SystemTimeScope::Current => Some(None),
        SystemTimeScope::AsOf(_)
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. } => Some(system_time.as_of_ordinal()),
        SystemTimeScope::AllVersions => None,
    }
}

#[cfg(test)]
mod tests {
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
}
