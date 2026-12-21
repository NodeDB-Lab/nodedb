// SPDX-License-Identifier: BUSL-1.1

//! Apply a committed collection write only to the collection incarnation its
//! proposer planned against.
//!
//! The proposer stamps, for each collection the write names, the incarnation
//! its catalog held. On this replica:
//!
//! - The collection still holds that incarnation: the write applies.
//! - The collection is gone, or holds another incarnation: the write is
//!   superseded. It concludes with a final refusal counted as durable, and
//!   changes nothing. This covers a purge followed by a same-name create, and
//!   the source of a MOVE TENANT, whose cutover re-issued every row into the
//!   target before it moved the catalog row. Applying the write to the target
//!   applies it twice.
//! - The write names no incarnation (`Hlc::ZERO`): it applies by key alone.
//!   Only a write can be unstamped. Every committed collection row holds a
//!   non-zero incarnation.
//!
//! The decision needs no WAL tombstone, so it holds after tombstone GC.
//!
//! An array the write names follows the same rule against the array mirror,
//! under the array incarnation's own gate.
//!
//! The write routes and reaches its core's queue under each collection's
//! gate held shared. A purge or a MOVE TENANT reclaim of the key holds the
//! gate exclusive, so a routed write is on its core before the reclaim.

use nodedb_types::{CollectionKey, Hlc};

use nodedb_cluster::calvin::types::IncarnationKind;

use crate::control::array_catalog::ArrayCatalog;
use crate::control::array_catalog::named_incarnation::{
    array_gate_key, array_holds_incarnation, read_mirror,
};
use crate::control::security::catalog::SystemCatalog;
use crate::control::state::SharedState;
use crate::control::wal_replication::CollectionIncarnation;
use crate::control::write_gate::{self, GateKey, SharedGate};
use crate::types::{DatabaseId, TenantId};

/// Where a committed collection write goes.
pub(super) enum CollectionRoute {
    /// The write applies. The gates stay held until it is on its core.
    Apply(Vec<SharedGate>),
    /// A collection the write names no longer holds its incarnation.
    Superseded,
}

/// The gate key `named` stands for in `database_id`: a plan's qualified
/// name or a bare name. Any other form is an error.
fn key_of<'a>(
    database_id: DatabaseId,
    named: &'a str,
) -> Result<CollectionKey<'a>, nodedb_types::CollectionKeyError> {
    CollectionKey::from_relation_name(database_id, named)
}

/// Route a write of `tenant_id` in `database_id` that names `named`. A
/// collection takes its collection gate. An array takes its own
/// incarnation's gate, never a same-name collection's.
pub(super) async fn route(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    named: &[CollectionIncarnation],
) -> crate::Result<CollectionRoute> {
    if named.is_empty() {
        return Ok(CollectionRoute::Apply(Vec::new()));
    }
    let mut keys = Vec::with_capacity(named.len());
    {
        let mirror = read_mirror(&state.array_catalog);
        for entry in named {
            match entry.kind {
                IncarnationKind::Collection => {
                    let key = key_of(database_id, &entry.collection)?;
                    keys.push(GateKey::Collection {
                        database_id: key.database_id().as_u64(),
                        tenant_id,
                        name: key.name().to_string(),
                    });
                }
                IncarnationKind::Array => match array_gate_key(
                    &mirror,
                    TenantId::new(tenant_id),
                    database_id,
                    &entry.collection,
                    entry.incarnation,
                )? {
                    Some(key) => keys.push(key),
                    // An unstamped write of an array this replica does not
                    // hold has nothing to write into.
                    None => return Ok(CollectionRoute::Superseded),
                },
            }
        }
    }
    let gates = write_gate::shared_all(keys).await;
    let arrays = read_mirror(&state.array_catalog);
    if applies(
        state.credentials.catalog(),
        &arrays,
        tenant_id,
        database_id,
        named,
    )? {
        Ok(CollectionRoute::Apply(gates))
    } else {
        Ok(CollectionRoute::Superseded)
    }
}

/// Whether every collection and array of `named` still holds the
/// incarnation its proposer stamped, in this node's committed catalog and
/// array mirror.
pub(super) fn applies(
    catalog: &SystemCatalog,
    arrays: &ArrayCatalog,
    tenant_id: u64,
    database_id: DatabaseId,
    named: &[CollectionIncarnation],
) -> crate::Result<bool> {
    for entry in named {
        let holds = match entry.kind {
            // An array that moved or is gone holds nothing this write can
            // mutate.
            IncarnationKind::Array => array_holds_incarnation(
                arrays,
                TenantId::new(tenant_id),
                database_id,
                &entry.collection,
                entry.incarnation,
            )?,
            IncarnationKind::Collection if entry.incarnation == Hlc::ZERO => true,
            // Refusing a moved collection's write is correct: the cutover
            // drained the source and re-issued every row into the target.
            IncarnationKind::Collection => catalog.holds_incarnation(
                database_id,
                tenant_id,
                &entry.collection,
                entry.incarnation,
            )?,
        };
        if !holds {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "collection_route_tests.rs"]
mod tests;
