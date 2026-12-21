// SPDX-License-Identifier: BUSL-1.1

//! The incarnation of an array a transaction names, read from this node's
//! array mirror.
//!
//! A Calvin transaction and a committed redo name each array they write by
//! its database-qualified name, with the incarnation the proposer planned
//! against. The array's own gate (`write_gate::GateKey::Array`) and its own
//! catalog decide the write. A same-name collection never shares either.

use std::sync::RwLockReadGuard;

use nodedb_types::{CollectionKey, CollectionKeyError, Hlc};

use super::cell_route::{CellRoute, gate_incarnation, route};
use super::registry::{ArrayCatalog, ArrayCatalogHandle};
use crate::control::write_gate::GateKey;
use crate::types::{DatabaseId, TenantId};

/// The `(database, name)` key `named` stands for in `database_id`. A name
/// that is not this database's qualified form is an error.
fn key_of(database_id: DatabaseId, named: &str) -> Result<CollectionKey<'_>, CollectionKeyError> {
    CollectionKey::from_qualified_str(database_id, named)
}

/// Read `handle`'s mirror. A poisoned lock still holds a whole mirror: every
/// writer replaces entries in one step.
pub(crate) fn read_mirror(handle: &ArrayCatalogHandle) -> RwLockReadGuard<'_, ArrayCatalog> {
    match handle.read() {
        Ok(mirror) => mirror,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// The incarnation `mirror` holds for the array `named` in `database_id`.
/// `Hlc::ZERO` when the mirror holds no such array.
pub(crate) fn array_incarnation_of(
    mirror: &ArrayCatalog,
    tenant_id: TenantId,
    database_id: DatabaseId,
    named: &str,
) -> Result<Hlc, CollectionKeyError> {
    let key = key_of(database_id, named)?;
    Ok(mirror
        .lookup_by_name_in_database(tenant_id, key.database_id(), key.name())
        .map_or(Hlc::ZERO, |entry| entry.incarnation))
}

/// The gate a write of the array `named` at `incarnation` holds shared.
/// `None` when an unstamped write names no array.
pub(crate) fn array_gate_key(
    mirror: &ArrayCatalog,
    tenant_id: TenantId,
    database_id: DatabaseId,
    named: &str,
    incarnation: Hlc,
) -> Result<Option<GateKey>, CollectionKeyError> {
    let key = key_of(database_id, named)?;
    Ok(gate_incarnation(
        mirror,
        tenant_id,
        key.database_id(),
        key.name(),
        incarnation,
    )
    .map(GateKey::Array))
}

/// Whether the array `named` in `database_id` still holds `incarnation`
/// under its own key. An array that moved or is gone does not: a write
/// planned against it has nothing to mutate there.
pub(crate) fn array_holds_incarnation(
    mirror: &ArrayCatalog,
    tenant_id: TenantId,
    database_id: DatabaseId,
    named: &str,
    incarnation: Hlc,
) -> Result<bool, CollectionKeyError> {
    let key = key_of(database_id, named)?;
    Ok(route(
        mirror,
        tenant_id,
        key.database_id(),
        key.name(),
        incarnation,
    ) == CellRoute::Here)
}

#[cfg(test)]
#[path = "named_incarnation_tests.rs"]
mod tests;
