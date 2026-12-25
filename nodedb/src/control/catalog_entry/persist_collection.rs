// SPDX-License-Identifier: BUSL-1.1

//! The one way a mutated `StoredCollection` reaches durable storage.

use crate::control::security::catalog::StoredCollection;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::CatalogEntry;

/// Persist a mutated `StoredCollection` through the replicated metadata path.
///
/// A bare `catalog.put_collection` is never correct for a descriptor the
/// replicated catalog also owns, for two independent reasons:
///
/// * **Divergence** — the write lands only on the node that made it, so any
///   node coordinating a later operation reads a different descriptor.
/// * **A wedged apply loop** — the propose path stamps `descriptor_version` as
///   `prior + 1` and the apply path enforces that a given version always
///   carries the same bytes. Mutating the persisted record in place leaves the
///   local copy at version N no longer byte-equal to the replicated entry at
///   version N, so replaying that entry after a restart raises
///   `DescriptorVersionAnomaly`. The metadata applier treats that as a durable
///   apply failure and stops advancing its watermark — permanently. Every
///   later metadata operation on the node, descriptor leases included, then
///   times out, which presents as a database that starts cleanly and fails
///   every query.
///
/// The apply re-registers the collection on every Data Plane core of this
/// node, and this call awaits that register. A buffered entry applies
/// nothing until COMMIT. The returned outcome tells the caller which of the
/// two happened.
pub async fn persist_collection_replicated(
    state: &SharedState,
    coll: &StoredCollection,
) -> crate::Result<crate::control::propose_outcome::ProposeOutcome> {
    let entry = CatalogEntry::PutCollection(Box::new(coll.clone()));
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry).await
}

/// Union ingest-inferred fields into a collection's schema projection and
/// persist the result through the replicated metadata path.
///
/// `time_column` is the column a timeseries ingest inferred for the row
/// time. [`crate::control::security::catalog::merge_inferred_fields`] decides
/// whether the collection's projection takes it.
///
/// Returns `true` when the projection changed and a new descriptor version was
/// proposed, `false` when the collection is absent or already carries every
/// inferred field (the overwhelmingly common case on a steady ingest stream —
/// no proposal is made).
///
/// The schema projection is rebuildable control-plane state, but the record it
/// lives in is not: it is the replicated collection descriptor. Writing the
/// merged fields straight to local redb satisfies the projection and breaks
/// the descriptor — see the divergence and wedged-apply-loop reasoning on
/// [`persist_collection_replicated`]. Going through the proposer instead makes
/// the merge a real descriptor version, which is both replicated to every node
/// and replay-safe.
///
/// The union is made on the record read under the preparation lock, so two
/// flushes that infer different fields both stay, and a concurrent ALTER is
/// not reverted.
pub async fn merge_collection_fields_replicated(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    time_column: Option<&(String, String)>,
    inferred_fields: &[(String, String)],
) -> crate::Result<bool> {
    let Some(coll) = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, name)?
    else {
        return Ok(false);
    };
    // Nothing to add is the common case on a steady stream, and it takes no
    // lock.
    if !crate::control::security::catalog::merge_inferred_fields(
        &mut coll.clone(),
        time_column,
        inferred_fields,
    ) {
        return Ok(false);
    }
    let mut merged = false;
    crate::control::metadata_proposer::update_collection(state, &coll, |row| {
        merged = crate::control::security::catalog::merge_inferred_fields(
            row,
            time_column,
            inferred_fields,
        );
        merged
    })
    .await?;
    Ok(merged)
}
