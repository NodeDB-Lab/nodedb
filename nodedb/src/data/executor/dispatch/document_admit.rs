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
#[path = "document_admit_tests.rs"]
mod tests;
