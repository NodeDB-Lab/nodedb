// SPDX-License-Identifier: BUSL-1.1

//! Footprints of CRDT ops.
//!
//! Each op keys its collection, whose Loro document and sparse projection
//! it reads or writes. A validated apply also reads and writes the tenant's
//! CRDT state: the constraint validator, its dead-letter and deferred
//! queues, and the array surrogate registry. Its foreign-key checks read
//! each referent collection the collection's constraint set names, which
//! the core's CRDT state resolves. A sync frame also advances its stream's
//! high-water mark. A compaction publishes every CRDT engine of the core.

use nodedb_physical::physical_plan::CrdtOp;
use nodedb_types::QualifiedCollection;

use crate::types::TenantId;

use super::class::{Footprint, Scope};
use super::keys::{KeySet, read_of};

pub(super) fn crdt_footprint(op: &CrdtOp, scope: &Scope<'_>) -> Footprint {
    match op {
        CrdtOp::Read { collection, .. }
        | CrdtOp::ReadAtVersion { collection, .. }
        | CrdtOp::GetVersionVector { collection }
        | CrdtOp::ExportDelta { collection, .. }
        | CrdtOp::BuildMergeDelta { collection, .. }
        // A restore previews its delta and writes nothing.
        | CrdtOp::RestoreToVersion { collection, .. } => read_of(collection, scope),
        CrdtOp::PreviewApply { collection, .. } => {
            validated(collection, scope.tenant, scope).read()
        }
        CrdtOp::Apply {
            collection,
            provenance,
            ..
        } => validated(collection, scope.tenant, scope)
            .sync(provenance.as_ref())
            .write(),
        CrdtOp::ApplyAuthenticated {
            collection,
            provenance,
            ..
        } => validated(collection, scope.tenant, scope)
            .sync(Some(provenance))
            .write(),
        CrdtOp::ImportSnapshot {
            tenant_id,
            collection,
            ..
        } => validated(collection, TenantId::new(*tenant_id), scope).write(),
        // Constraints and policies live in the tenant-wide validator.
        CrdtOp::SetConstraints { collection, .. }
        | CrdtOp::DropConstraints { collection, .. }
        | CrdtOp::SetPolicy { collection, .. } => KeySet::new(scope)
            .collection(collection)
            .crdt_tenant_of(scope.tenant)
            .write(),
        CrdtOp::ReadConstraints { collection } | CrdtOp::GetPolicy { collection } => {
            KeySet::new(scope)
                .collection(collection)
                .crdt_tenant_of(scope.tenant)
                .read()
        }
        CrdtOp::ListInsert { collection, .. }
        | CrdtOp::ListDelete { collection, .. }
        | CrdtOp::ListMove { collection, .. }
        | CrdtOp::DocUpsert { collection, .. }
        | CrdtOp::DocDelete { collection, .. }
        | CrdtOp::DocDeleteMany { collection, .. }
        | CrdtOp::DocTruncate { collection, .. } => KeySet::new(scope)
            .collection(collection)
            .crdt_tenant_of(scope.tenant)
            .write(),
        // The compaction publishes a checkpoint of every CRDT engine.
        CrdtOp::CompactAtVersion { .. } => Footprint::Core,
    }
}

/// The keys of a validated apply into `collection` of `tenant`: the
/// collection, the tenant's CRDT state, and each foreign-key referent.
fn validated<'s>(
    collection: &QualifiedCollection,
    tenant: TenantId,
    scope: &'s Scope<'s>,
) -> KeySet<'s> {
    let referents = scope
        .registry
        .crdt_referents(scope.db, tenant, collection.as_str());
    referents.iter().fold(
        KeySet::new(scope)
            .collection(collection)
            .crdt_tenant_of(tenant),
        |keys, referent| keys.stored(referent),
    )
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
