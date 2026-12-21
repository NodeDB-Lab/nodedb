// SPDX-License-Identifier: BUSL-1.1

//! Footprints of array ops.
//!
//! An array keys by its database and the stored name its writes go by,
//! the name an install arms. An array read reads tiles an install flushes,
//! so it keys the array too. A sync frame, a write with sync provenance,
//! also keys the high-water mark of its stream.

use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{ArrayOp, ClusterArrayOp};
use nodedb_types::sync::wire::SyncProvenance;

use super::class::{Footprint, Scope};
use super::keys::KeySet;

pub(super) fn array_footprint(op: &ArrayOp, scope: &Scope) -> Footprint {
    match op {
        ArrayOp::Slice { array_id, .. }
        | ArrayOp::Aggregate { array_id, .. }
        | ArrayOp::SurrogateBitmapScan { array_id, .. } => {
            KeySet::new(scope).array(array_id).read()
        }
        ArrayOp::Elementwise { left, right, .. } => {
            KeySet::new(scope).array(left).array(right).read()
        }
        ArrayOp::Put {
            array_id,
            provenance,
            ..
        }
        | ArrayOp::Delete {
            array_id,
            provenance,
            ..
        } => sync_write(array_id, provenance, scope),
        // Opening an array loads its state into the core.
        ArrayOp::OpenArray { array_id, .. }
        | ArrayOp::Flush { array_id, .. }
        | ArrayOp::Compact { array_id, .. }
        | ArrayOp::DropArray { array_id }
        | ArrayOp::PurgeArrayDrop { array_id } => KeySet::new(scope).array(array_id).write(),
        ArrayOp::RekeyArray { array_id, target } => {
            KeySet::new(scope).array(array_id).array(target).write()
        }
    }
}

pub(super) fn cluster_array_footprint(op: &ClusterArrayOp, scope: &Scope) -> Footprint {
    match op {
        ClusterArrayOp::Slice { array_id, .. } | ClusterArrayOp::Agg { array_id, .. } => {
            KeySet::new(scope).array(array_id).read()
        }
        ClusterArrayOp::Elementwise { left, right, .. } => {
            KeySet::new(scope).array(left).array(right).read()
        }
        ClusterArrayOp::Put { array_id, .. }
        | ClusterArrayOp::Delete { array_id, .. }
        | ClusterArrayOp::Flush { array_id, .. }
        | ClusterArrayOp::Compact { array_id, .. } => KeySet::new(scope).array(array_id).write(),
    }
}

/// A write of `array_id`, and of the stream mark a sync frame advances.
fn sync_write(array_id: &ArrayId, provenance: &Option<SyncProvenance>, scope: &Scope) -> Footprint {
    KeySet::new(scope)
        .array(array_id)
        .sync(provenance.as_ref())
        .write()
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
