// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Crdt`.
//!
//! Every surrogate is rebuilt verbatim from the record; `entry.rs` binds the
//! whole plan afterwards. A `CrdtApply` carrying `Surrogate::ZERO` is refused
//! there: every apply carries the surrogate its coordinator bound.

use super::super::decode_sync_engines;
use super::super::types::ConstraintChangeOp;
use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, ReturningSpec};
use nodedb_types::QualifiedCollection;

pub(super) struct ApplyArgs<'a> {
    pub(super) collection: &'a str,
    pub(super) document_id: &'a str,
    pub(super) delta: &'a [u8],
    pub(super) peer_id: u64,
    pub(super) provenance_bytes: &'a Option<Vec<u8>>,
    pub(super) constraint_version_required: u64,
    pub(super) expected_frontier_digest: Option<[u8; 32]>,
    pub(super) auth_user_id: u64,
    pub(super) auth_device_id: u64,
    pub(super) auth_seq_no: u64,
    pub(super) delta_signature: [u8; 32],
    pub(super) signing_required: bool,
    pub(super) authenticated: bool,
    /// Leader-assigned surrogate carried on the wire.
    pub(super) carried_surrogate: u32,
    /// The valid-time change the leader admitted, carried on the wire.
    pub(super) valid_time: nodedb_physical::physical_plan::ValidTimeChange,
    /// See `CrdtOp::ApplyAuthenticated::interval_only`. Only an
    /// authenticated apply carries it.
    pub(super) interval_only: bool,
}

pub(super) fn apply(database_id: DatabaseId, args: ApplyArgs<'_>) -> crate::Result<PhysicalPlan> {
    let ApplyArgs {
        collection,
        document_id,
        delta,
        peer_id,
        provenance_bytes,
        constraint_version_required,
        expected_frontier_digest,
        auth_user_id,
        auth_device_id,
        auth_seq_no,
        delta_signature,
        signing_required,
        authenticated,
        carried_surrogate,
        valid_time,
        interval_only,
    } = args;
    let surrogate = nodedb_types::Surrogate::new(carried_surrogate);
    let provenance = decode_sync_engines::decode_provenance(provenance_bytes)?;
    if authenticated {
        let provenance = provenance.ok_or_else(|| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: "authenticated CRDT replay is missing sync provenance".into(),
        })?;
        Ok(PhysicalPlan::Crdt(CrdtOp::ApplyAuthenticated {
            collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
            document_id: document_id.to_owned(),
            delta: delta.to_vec(),
            peer_id,
            mutation_id: 0,
            surrogate,
            provenance,
            constraint_version_required,
            expected_frontier_digest,
            auth_user_id,
            auth_device_id,
            auth_seq_no,
            delta_signature,
            signing_required,
            valid_time,
            interval_only,
        }))
    } else {
        Ok(PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
            document_id: document_id.to_owned(),
            delta: delta.to_vec(),
            peer_id,
            mutation_id: 0,
            surrogate,
            provenance,
            constraint_version_required,
            expected_frontier_digest,
            valid_time,
        }))
    }
}

/// Per-collection Loro doc import — no surrogate, no provenance. Every
/// replica applies the same snapshot via the same idempotent Loro merge,
/// converging deterministically.
pub(super) fn import_collection(
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
    bytes: &[u8],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Crdt(CrdtOp::ImportSnapshot {
        tenant_id,
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        bytes: bytes.to_vec(),
    }))
}

/// Narrow a wire `u64` list position/index to the `usize` the live
/// `execute_crdt_list_*` handlers take. `usize::try_from` (never `as`): a
/// value that doesn't fit `usize` on this platform is a corrupt/incompatible
/// wire payload, not a value to silently truncate and replay at the wrong
/// position.
fn list_index(field: &str, value: u64) -> crate::Result<usize> {
    usize::try_from(value).map_err(|_| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("CrdtList {field}={value} does not fit usize on this platform"),
    })
}

/// Reconstruct `CrdtOp::ListInsert` from its wire intent. `surrogate` is the
/// parent document's identity, carried verbatim.
pub(super) fn list_insert(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: u64,
    fields: &[u8],
    surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Crdt(CrdtOp::ListInsert {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        list_path: list_path.to_owned(),
        index: list_index("index", index)?,
        fields: fields.to_vec(),
        surrogate,
    }))
}

/// Reconstruct `CrdtOp::ListDelete` from its wire intent. See
/// [`list_insert`] for the surrogate note.
pub(super) fn list_delete(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: u64,
    surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Crdt(CrdtOp::ListDelete {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        list_path: list_path.to_owned(),
        index: list_index("index", index)?,
        surrogate,
    }))
}

/// Reconstruct `CrdtOp::ListMove` from its wire intent. `from_index` and
/// `to_index` are narrowed independently so a value that fits one but not
/// the other still surfaces as a typed decode error rather than silently
/// substituting. See [`list_insert`] for the surrogate note.
pub(super) fn list_move(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    list_path: &str,
    from_index: u64,
    to_index: u64,
    surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    let surrogate = nodedb_types::Surrogate::new(surrogate);
    Ok(PhysicalPlan::Crdt(CrdtOp::ListMove {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        list_path: list_path.to_owned(),
        from_index: list_index("from_index", from_index)?,
        to_index: list_index("to_index", to_index)?,
        surrogate,
    }))
}

/// Reconstruct `CrdtOp::DocDelete` from its wire intent. The row's own
/// top-level `surrogate` is carried across the wire and rebuilt via
/// `Surrogate::new`. `None`: the key is unbound, so no row matches.
pub(super) fn doc_delete(
    database_id: DatabaseId,
    collection: &str,
    document_id: &str,
    surrogate: Option<u32>,
    returning: Option<ReturningSpec>,
    rls_filters: &[u8],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        document_id: document_id.to_owned(),
        surrogate: surrogate.map(nodedb_types::Surrogate::new),
        // Carried on the record — a replay re-executes this write for the
        // originating request, not only for the follower's own state.
        returning,
        rls_filters: rls_filters.to_vec(),
    }))
}

/// Reconstruct `CrdtOp::DocDeleteMany` from its wire intent. Each target
/// carries its key and optional `u32` surrogate (`None` for an unbound key).
pub(super) fn doc_delete_many(
    database_id: DatabaseId,
    collection: &str,
    targets: &[(String, Option<u32>)],
    returning: Option<ReturningSpec>,
    rls_filters: &[u8],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::from_stored(database_id, collection.to_owned())?,
        targets: targets
            .iter()
            .map(|(document_id, surrogate)| CrdtDeleteTarget {
                document_id: document_id.clone(),
                surrogate: surrogate.map(nodedb_types::Surrogate::new),
            })
            .collect(),
        returning,
        rls_filters: rls_filters.to_vec(),
    }))
}

pub(super) fn constraint_change(
    database_id: DatabaseId,
    collection: &str,
    op: &ConstraintChangeOp,
    constraint_version: u64,
    constraints: &[Vec<u8>],
) -> crate::Result<PhysicalPlan> {
    let collection = QualifiedCollection::from_stored(database_id, collection.to_owned())?;
    Ok(match op {
        ConstraintChangeOp::Set => PhysicalPlan::Crdt(CrdtOp::SetConstraints {
            collection,
            constraint_version,
            constraints: constraints.to_vec(),
        }),
        ConstraintChangeOp::Drop => PhysicalPlan::Crdt(CrdtOp::DropConstraints {
            collection,
            constraint_version,
        }),
    })
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
