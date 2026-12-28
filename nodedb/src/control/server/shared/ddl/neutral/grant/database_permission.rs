// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral handlers for database-level GRANT and REVOKE statements.
//!
//! ```sql
//! GRANT ALL ON DATABASE <name> TO <user>;
//! GRANT CREATE COLLECTION ON DATABASE <name> TO <user>;
//! GRANT SELECT ON DATABASE <name> TO <user>;
//! GRANT DATABASE_READER ON DATABASE <name> TO <user>;
//! REVOKE ALL ON DATABASE <name> FROM <user>;
//! ```
//!
//! The database-owner gate, catalog resolution of the database id and grantee
//! user record, `ALL` privilege expansion, catalog propose + single-node
//! fallback, and `audit_record` run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].
//!
//! A privilege is stored in `_system.database_grants`. `DATABASE_OWNER`,
//! `DATABASE_EDITOR` and `DATABASE_READER` are roles: the user holds the role
//! scoped to that database, as `GRANT ROLE` stores one. Either form adds the
//! database to the user's `accessible_databases` set, until the last grant and
//! role on it are revoked.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use nodedb_types::id::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_database_owner_or_higher, require_superuser_for_target};
use super::role::{grant_roles_to_user, revoke_roles_from_user};
use super::support::status;

/// The database-scoped role `name` stands for in `ON DATABASE`, if any.
fn database_role(name: &str, db_id: DatabaseId) -> Option<Role> {
    if name.eq_ignore_ascii_case("DATABASE_OWNER") {
        Some(Role::DatabaseOwner(db_id))
    } else if name.eq_ignore_ascii_case("DATABASE_EDITOR") {
        Some(Role::DatabaseEditor(db_id))
    } else if name.eq_ignore_ascii_case("DATABASE_READER") {
        Some(Role::DatabaseReader(db_id))
    } else {
        None
    }
}

/// Expand `privilege` into the canonical keys persisted in `_system.database_grants`.
///
/// `ALL` expands to every database privilege. `CREATE COLLECTION` maps to
/// `"CREATE_COLLECTION"` so `GRANT CREATE COLLECTION ON DATABASE ...` matches
/// what `authorize_database_permission` queries. `SELECT` and `CONNECT` map to
/// themselves.
///
/// Any other name is refused with `42601`. A stored grant row of any name
/// opens the database to its grantee.
fn resolve_database_privileges(privilege: &str) -> Result<Vec<&'static str>, DdlError> {
    Ok(if privilege.eq_ignore_ascii_case("ALL") {
        vec!["ALL", "CREATE_COLLECTION", "SELECT"]
    } else if privilege.eq_ignore_ascii_case("CREATE COLLECTION")
        || privilege.eq_ignore_ascii_case("CREATE_COLLECTION")
    {
        vec!["CREATE_COLLECTION"]
    } else if privilege.eq_ignore_ascii_case("SELECT") {
        vec!["SELECT"]
    } else if privilege.eq_ignore_ascii_case("CONNECT") {
        vec!["CONNECT"]
    } else {
        return Err(DdlError::new(
            "42601",
            format!("unknown database permission: {privilege}"),
        ));
    })
}

/// Resolve `db_name` and `grantee`, enforcing database ownership (or cluster_admin / superuser)
/// before revealing missing databases and tenant-scoping `grantee` for non-superusers.
fn authorize_and_resolve_database_grant(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    db_name: &str,
    grantee: &str,
    action: &str,
    target_action: &str,
) -> Result<(DatabaseId, StoredUser), DdlError> {
    let catalog = state.credentials.catalog();

    let db_id = catalog
        .get_database_id_by_name(db_name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup", &e))?;

    require_database_owner_or_higher(state, identity, db_id, action)?;

    let db_id = db_id
        .ok_or_else(|| DdlError::new("42704", format!("database '{db_name}' does not exist")))?;

    // Resolve the target user_id from the grantee name, scoped to the caller's
    // tenant unless superuser. A user created earlier in the transaction counts.
    let user_record = super::super::role_checks::visible_user_in(state, identity, grantee)
        .ok_or_else(|| DdlError::new("42704", format!("user '{grantee}' does not exist")))?;
    require_superuser_for_target(identity, &user_record, target_action)?;
    Ok((db_id, user_record))
}

/// Handle `GRANT <privilege> ON DATABASE <name> TO <user>`.
///
/// Accepted privileges: `ALL`, `CREATE COLLECTION`, `SELECT`, `CONNECT`, and the
/// roles `DATABASE_OWNER`, `DATABASE_EDITOR`, `DATABASE_READER`. `ALL` covers the
/// privileges and no role.
pub async fn grant_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    privilege: &str,
    db_name: &str,
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, user_record) = authorize_and_resolve_database_grant(
        state,
        identity,
        db_name,
        grantee,
        &format!("GRANT ON DATABASE {db_name}"),
        "grant database permissions to",
    )?;

    if let Some(role) = database_role(privilege, db_id) {
        return grant_roles_to_user(state, identity, &[role.to_string()], &user_record).await;
    }

    let privileges = resolve_database_privileges(privilege)?;

    for priv_name in &privileges {
        propose_catalog_entry_async(
            state,
            &CatalogEntry::PutDatabaseGrant {
                db_id: db_id.as_u64(),
                user_id: user_record.user_id,
                privilege: (*priv_name).to_string(),
            },
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("catalog propose", &e))?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("GRANT {} ON DATABASE {} TO {}", privilege, db_name, grantee),
    );

    Ok(status("GRANT"))
}

/// Handle `REVOKE <privilege> ON DATABASE <name> FROM <user>`.
pub async fn revoke_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    privilege: &str,
    db_name: &str,
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, user_record) = authorize_and_resolve_database_grant(
        state,
        identity,
        db_name,
        grantee,
        &format!("REVOKE ON DATABASE {db_name}"),
        "revoke database permissions from",
    )?;

    if let Some(role) = database_role(privilege, db_id) {
        return revoke_roles_from_user(state, identity, &[role.to_string()], &user_record).await;
    }

    let privileges = resolve_database_privileges(privilege)?;

    for priv_name in &privileges {
        propose_catalog_entry_async(
            state,
            &CatalogEntry::DeleteDatabaseGrant {
                db_id: db_id.as_u64(),
                user_id: user_record.user_id,
                privilege: (*priv_name).to_string(),
            },
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("catalog propose", &e))?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "REVOKE {} ON DATABASE {} FROM {}",
            privilege, db_name, grantee
        ),
    );

    Ok(status("REVOKE"))
}

#[cfg(test)]
#[path = "database_permission_tests.rs"]
mod tests;
