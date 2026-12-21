// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for CRDT-engine operations.
//!
//! No CRDT read carries a filter slot: a document read returns the merged Loro
//! state and a delta export returns the oplog those states were built from.
//! Reads of row content therefore refuse while a tree governs the collection,
//! while reads of collection configuration — the installed constraint set, the
//! conflict policy, the oplog version vector — carry no row content and pass.
//!
//! Mutations name the document they act on rather than selecting it with a
//! predicate, so they take the blanket level check.

use nodedb_physical::physical_plan::CrdtOp;

use super::context::PermCtx;

const ROW_CONTENT_REASON: &str =
    "the CRDT read returns merged document state through a payload that carries no subtree filter";

const TRUNCATE_REASON: &str =
    "a truncate removes every row without reading one, so no row is checked against the subtree";

const MERGED_WRITE_REASON: &str =
    "the CRDT mutation merges into or deletes document state without a per-row subtree write check";

/// Exhaustive over [`CrdtOp`] so a new CRDT operation forces a decision
/// between filtering, refusing, and no-op.
pub(super) fn apply_crdt(ctx: &PermCtx<'_>, op: &CrdtOp) -> crate::Result<()> {
    match op {
        // Refuse: all four return stored row content — the current state, a
        // historical state, the oplog deltas those states were built from, or
        // the state a delta would produce — and none has a slot the subtree
        // filter could occupy.
        CrdtOp::Read { collection, .. }
        | CrdtOp::ReadAtVersion { collection, .. }
        | CrdtOp::ExportDelta { collection, .. }
        | CrdtOp::PreviewApply { collection, .. }
        | CrdtOp::BuildMergeDelta { collection, .. } => {
            ctx.refuse_if_tree(collection, ROW_CONTENT_REASON)
        }

        // No-op: collection configuration and sync bookkeeping. The installed
        // constraint set, the conflict-resolution policy, and the oplog
        // version vector describe the collection, not its rows.
        CrdtOp::ReadConstraints { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::GetVersionVector { .. } => Ok(()),

        // Refuse: truncate removes every row without reading one.
        CrdtOp::DocTruncate { collection, .. } => ctx.refuse_if_tree(collection, TRUNCATE_REASON),

        // Refuse: CRDT mutations carry no per-row subtree write gate and act on
        // merged/deleted Loro document state in the Data Plane.
        CrdtOp::Apply { collection, .. }
        | CrdtOp::ApplyAuthenticated { collection, .. }
        | CrdtOp::ImportSnapshot { collection, .. }
        | CrdtOp::RestoreToVersion { collection, .. }
        | CrdtOp::ListInsert { collection, .. }
        | CrdtOp::ListMove { collection, .. }
        | CrdtOp::DocUpsert { collection, .. }
        | CrdtOp::DocDelete { collection, .. }
        | CrdtOp::DocDeleteMany { collection, .. }
        | CrdtOp::ListDelete { collection, .. }
        | CrdtOp::CompactAtVersion { collection, .. } => {
            ctx.refuse_if_tree(collection, MERGED_WRITE_REASON)
        }

        // No-op: the constraint and policy DDL configure the collection rather
        // than acting on rows.
        CrdtOp::SetConstraints { .. }
        | CrdtOp::DropConstraints { .. }
        | CrdtOp::SetPolicy { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
