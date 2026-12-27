// SPDX-License-Identifier: BUSL-1.1

//! Footprints of document ops.
//!
//! A row write keys the collections it writes and the sum targets it folds
//! into, as the config-pin rule names them. A join write's source rows
//! arrive resolved on the plan, so the write reads no source collection.

use nodedb_physical::physical_plan::{DocumentOp, document_pin_needs};

use super::class::{Footprint, Scope};
use super::keys::{KeySet, read_of, write_of};

pub(super) fn document_footprint(op: &DocumentOp, scope: &Scope) -> Footprint {
    match op {
        DocumentOp::PointGet { collection, .. }
        | DocumentOp::Scan { collection, .. }
        | DocumentOp::RangeScan { collection, .. }
        | DocumentOp::IndexLookup { collection, .. }
        | DocumentOp::IndexedFetch { collection, .. }
        | DocumentOp::EstimateCount { collection, .. }
        | DocumentOp::MaterializeScan { collection, .. } => read_of(collection, scope),
        DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::ApplyBalanceDelta { .. }
        | DocumentOp::ResolvedWrite { .. } => row_write(op, scope),
        // A register installs the collection's conflict policy and incarnation
        // in the CRDT state of the tenant.
        DocumentOp::Register { collection, .. } => KeySet::new(scope)
            .collection(collection)
            .crdt_tenant()
            .write(),
        // Index ops write the collection alone.
        DocumentOp::DropIndex { collection, .. } | DocumentOp::BackfillIndex { collection, .. } => {
            write_of(collection, scope)
        }
        DocumentOp::RegisterBatch(specs) => {
            let mut keys = KeySet::new(scope);
            for spec in specs {
                keys = keys.collection(&spec.collection);
            }
            keys.crdt_tenant().write()
        }
        DocumentOp::InsertSelect {
            target_collection, ..
        } => write_of(target_collection, scope),
        // The resolve pass reads what the wrapped write writes.
        DocumentOp::ResolveWrite(inner) => document_footprint(inner, scope),
    }
}

/// The write of every collection and sum target `op` writes.
fn row_write(op: &DocumentOp, scope: &Scope) -> Footprint {
    let needs = document_pin_needs(op);
    let mut keys = KeySet::new(scope);
    for (_, collection) in &needs.writes {
        keys = keys.stored(collection);
    }
    for targets in &needs.sum_targets {
        for target in &targets.resolved {
            keys = keys.sum_target(&target.target_collection);
        }
    }
    keys.write()
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
