// SPDX-License-Identifier: BUSL-1.1

//! Apply User catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::{StoredUser, SystemCatalog, catalog_err};
use crate::control::security::role_assignment;

use super::outcome::{ApplyOutcome, ApplyRefusal};

/// Write the user, unless an active user names a role that is neither built
/// in nor defined in its tenant at this log position, or another identity
/// already owns the username (see [`same_account`]).
///
/// Updates to an existing user (`ALTER USER`, `GRANT`/`REVOKE ROLE`,
/// `ALTER SERVICE ACCOUNT`) carry the existing `(user_id, tenant_id)` and
/// apply normally; a racing `CREATE USER` for an already-taken name carries a
/// distinct `user_id` and is refused cleanly without halting metadata apply.
pub fn put(stored: &StoredUser, catalog: &SystemCatalog) -> crate::Result<ApplyOutcome> {
    if let Some(existing) = catalog
        .get_user(&stored.username)
        .map_err(|e| catalog_err(&format!("get_user '{}'", stored.username), e))?
        && !same_account(&existing, stored)
    {
        let detail = format!(
            "user '{}' already exists (user_id {}, tenant {})",
            stored.username, existing.user_id, existing.tenant_id
        );
        tracing::warn!(
            user = %stored.username,
            user_id = stored.user_id,
            existing_user_id = existing.user_id,
            %detail,
            "catalog_entry: user entry refused at log position"
        );
        return Ok(ApplyOutcome::Refused(ApplyRefusal::CatalogConflict {
            detail,
        }));
    }
    if stored.is_active {
        let roles = catalog.load_all_roles()?;
        if let Err(refusal) = role_assignment::check_stored_user(stored, &roles) {
            tracing::warn!(
                user = %stored.username,
                %refusal,
                "catalog_entry: user entry refused; it names an undefined role"
            );
            return Ok(ApplyOutcome::Refused(refusal.into()));
        }
    }
    catalog
        .put_user_advancing_next_user_id(stored)
        .map_err(|e| catalog_err(&format!("put_user '{}'", stored.username), e))?;
    Ok(ApplyOutcome::Applied)
}

/// Whether `stored` updates `existing`. The bootstrap superuser takes its id
/// from each node's own counter, so two nodes can hold it under two ids. An
/// update of a superuser, a demotion included, then lands on both, and they
/// agree on one id. A second create of the name never gets here: it checks
/// the name under the DDL preparation lock.
fn same_account(existing: &StoredUser, stored: &StoredUser) -> bool {
    existing.tenant_id == stored.tenant_id
        && (existing.user_id == stored.user_id || existing.is_superuser)
}

/// Fully remove the user record and its direct permission grants from redb.
/// `delete_user` is idempotent — a missing record on a fresh follower succeeds
/// (redb `remove` tolerates it).
pub fn delete(username: &str, catalog: &SystemCatalog) -> crate::Result<()> {
    let grantee = format!("user:{username}");
    catalog
        .delete_permissions_for_grantee(&grantee)
        .map_err(|e| catalog_err(&format!("delete_permissions_for_grantee '{grantee}'"), e))?;
    catalog
        .delete_user(username)
        .map_err(|e| catalog_err(&format!("delete_user '{username}'"), e))
}

#[cfg(test)]
#[path = "user_tests.rs"]
mod tests;
