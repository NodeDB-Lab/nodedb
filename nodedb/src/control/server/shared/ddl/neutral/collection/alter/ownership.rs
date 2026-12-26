// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION <name> OWNER TO <user>` — transfer collection ownership.
//!
//! The result type is the protocol-neutral [`DdlResult`] / [`DdlError`].
//!
//! The ownership change is applied by mutating the parent `StoredCollection`
//! and re-proposing it (NOT via a standalone `PutOwner`): the `OWNERS` redb
//! table is rewritten from `stored.owner` by the `PutCollection` `post_apply`
//! on every node, so a separate `PutOwner` will be silently overwritten the
//! next time anyone re-proposed the collection. The authorization gate, new-
//! owner existence check, the propose + single-node fallback
//! (`put_collection` + `install_replicated_owner`), and the audit are
//! unchanged, as is the `ALTER COLLECTION` command tag.

use crate::control::server::shared::ddl::neutral::rewrite_propose::rewrite_incarnation;
use nodedb_types::DatabaseId;

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::support::{err, load_active_collection, status};

/// ALTER COLLECTION <name> OWNER TO <user>
pub(super) async fn alter_collection_owner(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    new_owner: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    // Check authorization: current owner or admin. Owner rows are keyed by
    // database, so a collection outside the default database is only found
    // when the lookup carries the same `database_id` the row was written with.
    let current_owner = state.permissions.get_owner(
        "collection",
        database_id.as_u64(),
        identity.tenant_id,
        collection,
    );

    let is_current_owner = current_owner
        .as_ref()
        .is_some_and(|o| o == &identity.username);

    let is_admin = identity.is_superuser
        || identity.has_role(&crate::control::security::identity::Role::TenantAdmin);
    if !is_current_owner && !is_admin {
        return Err(err(
            "42501",
            "permission denied: only the current owner, superuser, or tenant_admin can transfer ownership",
        ));
    }

    // Verify new owner exists in the caller's tenant (unless superuser).
    super::super::super::auth_support::require_owner_candidate(state, identity, new_owner)?;

    // Mutate the parent `StoredCollection` and re-propose it: the
    // `OWNERS` redb table is canonical at boot time
    // (`PermissionStore::load_from`), but the `post_apply` for
    // `PutCollection` rewrites it from `stored.owner` on every
    // node — so the only way to keep an owner change durable
    // through subsequent ALTER COLLECTION calls is to also mutate
    // the parent record. A separate `PutOwner` will be silently
    // overwritten the next time anyone re-proposed the collection.
    let seen = load_active_collection(state, database_id, identity.tenant_id.as_u64(), collection)?;
    // Ownership gives a non-admin the right to transfer, so it is read again
    // on the locked row. An admin keeps the right across another transfer.
    rewrite_incarnation(state, &seen, |row| {
        if !is_admin && row.owner != identity.username {
            return Err(err(
                "40001",
                "the owner of the collection changed during the statement; retry it",
            ));
        }
        row.owner = new_owner.to_string();
        Ok(Vec::new())
    })
    .await?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "transferred ownership of collection '{collection}' from '{}' to '{new_owner}'",
            current_owner.unwrap_or_else(|| "<none>".to_string())
        ),
    );

    Ok(status("ALTER COLLECTION"))
}
