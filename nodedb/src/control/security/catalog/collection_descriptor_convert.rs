// SPDX-License-Identifier: BUSL-1.1

//! Bidirectional conversions between [`StoredCollection`] (catalog record)
//! and [`CollectionDescriptor`] (engine-agnostic sync wire type), so
//! `CREATE COLLECTION` and CRDT sync produce the same descriptor shape.
//!
//! `From<&StoredCollection> for CollectionDescriptor` is the emit side: it
//! reads only the 13 fields the descriptor carries, dropping ownership,
//! timestamps, and enforcement/index/constraint state that never travels
//! over sync. [`stored_from_descriptor`] is the receive side: it starts
//! from [`StoredCollection::new`] (which sets sane enforcement defaults
//! and a fresh `created_at`) and overlays only the descriptor-carried
//! fields.

use nodedb_types::sync::wire::CollectionDescriptor;

use super::collection::StoredCollection;

impl From<&StoredCollection> for CollectionDescriptor {
    fn from(stored: &StoredCollection) -> Self {
        Self {
            tenant_id: stored.tenant_id,
            database_id: stored.database_id,
            name: stored.name.clone(),
            collection_type: stored.collection_type.clone(),
            bitemporal: stored.bitemporal,
            crdt: stored.crdt,
            fields: stored.fields.clone(),
            primary: stored.primary,
            vector_primary: stored.vector_primary.clone(),
            partition_strategy: stored.partition_strategy.clone(),
            declared_primary_key: stored.declared_primary_key.clone(),
            descriptor_version: stored.descriptor_version,
            added_columns: stored.added_columns.clone(),
        }
    }
}

/// Materialize a [`StoredCollection`] from a synced [`CollectionDescriptor`].
///
/// `owner` is assigned to the receiving peer's identity — the descriptor
/// carries no owner, since ownership is a local catalog concept, not a
/// sync-wire one. All fields not carried by the descriptor (field_defs,
/// event_defs, indexes, constraints, `is_active`, etc.) are left at the
/// [`StoredCollection::new`] defaults.
pub(crate) fn stored_from_descriptor(
    descriptor: &CollectionDescriptor,
    owner: &str,
) -> StoredCollection {
    let mut stored = StoredCollection::new(descriptor.tenant_id, &descriptor.name, owner);
    stored.database_id = descriptor.database_id;
    stored.collection_type = descriptor.collection_type.clone();
    stored.bitemporal = descriptor.bitemporal;
    stored.crdt = descriptor.crdt;
    stored.fields = descriptor.fields.clone();
    stored.primary = descriptor.primary;
    stored.vector_primary = descriptor.vector_primary.clone();
    stored.partition_strategy = descriptor.partition_strategy.clone();
    stored.declared_primary_key = descriptor.declared_primary_key.clone();
    stored.descriptor_version = descriptor.descriptor_version;
    stored.added_columns = descriptor.added_columns.clone();
    stored
}

#[cfg(test)]
#[path = "collection_descriptor_convert_tests.rs"]
mod tests;
