// SPDX-License-Identifier: BUSL-1.1

//! Purge of a soft-deleted collection a `CREATE` replaces.
//!
//! A re-CREATE asks for a fresh collection, unlike `UNDROP`. The old catalog
//! row and its Data Plane storage keys go before the new collection registers
//! over the reused `{db}:{tenant}:{name}:` storage prefix. The caller runs
//! every check of the CREATE first, so an invalid CREATE leaves the dropped
//! incarnation intact.

use crate::control::propose_outcome::ProposeOutcome;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::catalog::propose_and_apply_async;
use crate::control::server::shared::ddl::neutral::audit_intent::record_action_intent;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::build_flags::err;

/// Purge the soft-deleted collection `name`. `label` names the object class in
/// the refusal. A purge of a committed row is refused inside a block.
pub(super) async fn purge_dropped(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    label: &str,
) -> Result<(), DdlError> {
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
    if !in_txn {
        record_action_intent(
            state,
            identity,
            Some(tenant_id),
            &format!("CREATE COLLECTION {name} purges its soft-deleted incarnation"),
        )?;
    }
    let purge = crate::control::catalog_entry::CatalogEntry::PurgeCollection {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: name.to_string(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    if let ProposeOutcome::Replicated { .. } = propose_and_apply_async(state, &purge).await?
        && catalog
            .get_collection(database_id, tenant_id.as_u64(), name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some()
    {
        return Err(err(
            "55006",
            format!(
                "the dropped {label} '{name}' is still being reclaimed; retry the CREATE once \
                 the reclaim finishes"
            ),
        ));
    }

    Ok(())
}
