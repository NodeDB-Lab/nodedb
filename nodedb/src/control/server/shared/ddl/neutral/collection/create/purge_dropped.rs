// SPDX-License-Identifier: BUSL-1.1

//! Purge of a soft-deleted collection a `CREATE` replaces.
//!
//! A re-CREATE asks for a fresh collection, unlike `UNDROP`. The old catalog
//! row and its Data Plane storage keys go before the new collection registers
//! over the reused `{db}:{tenant}:{name}:` storage prefix. The caller runs
//! every check of the CREATE first, so an invalid CREATE leaves the dropped
//! incarnation intact.

use std::collections::HashSet;

use nodedb_types::DatabaseId;

use crate::control::cascade::{DependentKind, collect_dependents};
use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::audit_intent::record_action_intent;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::build_flags::err;

/// What the name of a dropped collection holds under the preparation lock.
#[derive(Debug)]
enum Current {
    /// The dropped incarnation the statement read. It is purged.
    Dropped,
    /// Nothing: another statement purged it.
    Free,
    /// A live collection.
    Live(Box<StoredCollection>),
    /// Another incarnation, dropped since.
    DroppedAgain,
}

fn current(row: Option<StoredCollection>, dropped: &StoredCollection) -> Current {
    match row {
        None => Current::Free,
        Some(row) if row.is_active => Current::Live(Box::new(row)),
        Some(row) if row.incarnation == dropped.incarnation => Current::Dropped,
        Some(_) => Current::DroppedAgain,
    }
}

/// Purge the soft-deleted collection `dropped`. `label` names the object class
/// in the refusal. A purge of a committed row is refused inside a block, and so
/// is one while an object still names the collection.
///
/// The plan reads the row under the DDL preparation lock, and only the
/// incarnation the statement read, still dropped, is purged. Returns the live
/// collection that holds the name when another statement created or restored
/// one.
pub(super) async fn purge_dropped(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    dropped: &StoredCollection,
    label: &str,
) -> Result<Option<StoredCollection>, DdlError> {
    let (database_id, name) = (dropped.database_id, dropped.name.as_str());
    let tenant_id = identity.tenant_id;
    let catalog = state.credentials.catalog();
    // Overwriting a committed soft-deleted collection reclaims storage
    // irreversibly via PurgeCollection, so refuse inside an open txn.
    let in_txn = crate::control::server::shared::session::ddl_buffer::is_active();
    if in_txn
        && catalog
            .get_committed_collection(database_id, tenant_id.as_u64(), name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some_and(|c| !c.is_active)
    {
        return Err(DdlError::from_error(&crate::Error::NotInTransactionBlock {
            statement: "CREATE COLLECTION over soft-deleted collection".into(),
        }));
    }
    refuse_dependents(state, database_id, tenant_id.as_u64(), name, label)?;
    if !in_txn {
        record_action_intent(
            state,
            identity,
            Some(tenant_id),
            &format!("CREATE COLLECTION {name} purges its soft-deleted incarnation"),
        )?;
    }
    let mut found = Current::Free;
    let batch = propose_catalog_batch_async(state, |catalog| {
        found = current(
            catalog.get_collection(database_id, tenant_id.as_u64(), name)?,
            dropped,
        );
        Ok(match found {
            Current::Dropped => vec![CatalogEntry::PurgeCollection {
                database_id: database_id.as_u64(),
                tenant_id: tenant_id.as_u64(),
                name: name.to_string(),
                target_descriptor_version: 0,
                target_hlc: nodedb_types::Hlc::ZERO,
            }],
            _ => Vec::new(),
        })
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    match found {
        Current::Live(row) => return Ok(Some(*row)),
        Current::DroppedAgain => {
            return Err(err(
                "40001",
                format!("{label} '{name}' was created and dropped again; retry the CREATE"),
            ));
        }
        Current::Dropped | Current::Free => {}
    }
    if matches!(batch.outcome, BatchOutcome::Replicated { .. })
        && catalog
            .get_collection(database_id, tenant_id.as_u64(), name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some_and(|row| row.incarnation == dropped.incarnation)
    {
        return Err(err(
            "55006",
            format!(
                "the dropped {label} '{name}' is still being reclaimed; retry the CREATE once \
                 the reclaim finishes"
            ),
        ));
    }

    Ok(None)
}

/// Refuse the purge while a trigger, a policy or another object names the
/// dropped collection: it will otherwise act on the new one. The purge removes
/// an implicit sequence itself.
fn refuse_dependents(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    label: &str,
) -> Result<(), DdlError> {
    let dependents = collect_dependents(
        state.credentials.catalog(),
        database_id,
        tenant_id,
        name,
        &mut HashSet::new(),
    )
    .map_err(|error| DdlError::from_error(&error))?;
    let held: Vec<String> = dependents
        .iter()
        .filter(|dependent| dependent.kind != DependentKind::Sequence)
        .map(|dependent| format!("{}:{}", dependent.kind.as_str(), dependent.name))
        .collect();
    if held.is_empty() {
        return Ok(());
    }
    Err(err(
        "2BP01",
        format!(
            "cannot replace the dropped {label} '{name}': {} still name it; drop them first",
            held.join(", ")
        ),
    ))
}

#[cfg(test)]
#[path = "purge_dropped_tests.rs"]
mod tests;
