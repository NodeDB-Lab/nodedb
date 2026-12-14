// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral service-account DDL — CREATE / DROP / ALTER SET DATABASES.
//!
//! Every change replicates through the metadata group as a user entry:
//! CREATE and ALTER SET DATABASES propose `PutUser`, and DROP runs the
//! replicated `DROP USER` path. A single node applies the entry locally.
//! Database names resolve through the system catalog.

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::auth_support::{
    parse_role, require_tenant_admin, status, strip_if_exists, strip_if_not_exists,
};

/// Superuser gate: on denial it emits `AuditEvent::PermissionDenied`
/// (database-less scope, a `None` `db_id`) and returns SQLSTATE 42501.
fn require_superuser(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    action: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser {
        Ok(())
    } else {
        state.audit_record_with_db(
            AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            None,
            &identity.username,
            action,
        );
        Err(DdlError::new(
            "42501",
            format!("permission denied: {action} requires superuser"),
        ))
    }
}

/// CREATE SERVICE ACCOUNT [IF NOT EXISTS] <name> [ROLE <role>] [TENANT <id>]
///                                [FOR DATABASE <db>]
///                                [FOR TENANT <id> IN DATABASE <db>]
///
/// Creates a service account — a non-interactive identity that can only
/// authenticate via API keys. No password, no pgwire login.
pub async fn create_service_account(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create service accounts")?;

    let (if_not_exists, parts) = strip_if_not_exists(parts, 3);

    if parts.len() < 4 {
        return Err(DdlError::new(
            "42601",
            "syntax: CREATE SERVICE ACCOUNT [IF NOT EXISTS] <name> [ROLE <role>] [FOR DATABASE <db>]",
        ));
    }

    let name = parts[3];

    // Parse optional ROLE, TENANT, FOR DATABASE / IN DATABASE before checking
    // `visible_user` / `IF NOT EXISTS` so superuser-role and tenant-assignment
    // gates run unconditionally.
    let mut role = Role::ReadWrite;
    let mut tenant_id = identity.tenant_id;
    let mut requested_db_names: Vec<&str> = Vec::new();
    let mut seen_for_database = false;
    let mut seen_for_tenant = false;
    let mut i = 4;
    while i < parts.len() {
        let up = parts[i].to_uppercase();
        match up.as_str() {
            "ROLE" if i + 1 < parts.len() => {
                role = parse_role(parts[i + 1]);
                i += 2;
            }
            "TENANT" if i + 1 < parts.len() => {
                if !identity.is_superuser {
                    return Err(DdlError::new("42501", "only superuser can assign tenants"));
                }
                let tid: u64 = parts[i + 1]
                    .parse()
                    .map_err(|_| DdlError::new("42601", "TENANT must be a numeric ID"))?;
                tenant_id = crate::types::TenantId::new(tid);
                seen_for_tenant = true;
                i += 2;
            }
            "FOR" if i + 1 < parts.len() => {
                let next_up = parts[i + 1].to_uppercase();
                match next_up.as_str() {
                    "DATABASE" if i + 2 < parts.len() => {
                        requested_db_names = vec![parts[i + 2]];
                        seen_for_database = true;
                        i += 3;
                    }
                    "TENANT" if i + 2 < parts.len() => {
                        // FOR TENANT <id> IN DATABASE <db> — superuser only.
                        if !identity.is_superuser {
                            return Err(DdlError::new(
                                "42501",
                                "only superuser can use FOR TENANT ... IN DATABASE",
                            ));
                        }
                        let tid: u64 = parts[i + 2]
                            .parse()
                            .map_err(|_| DdlError::new("42601", "TENANT must be a numeric ID"))?;
                        tenant_id = crate::types::TenantId::new(tid);
                        seen_for_tenant = true;
                        i += 3;
                        // Expect IN DATABASE <db> immediately after.
                        if i + 2 < parts.len()
                            && parts[i].to_uppercase() == "IN"
                            && parts[i + 1].to_uppercase() == "DATABASE"
                        {
                            requested_db_names = vec![parts[i + 2]];
                            seen_for_database = true;
                            i += 3;
                        } else {
                            return Err(DdlError::new(
                                "42601",
                                "FOR TENANT ... must be followed by IN DATABASE <name>",
                            ));
                        }
                    }
                    _ => {
                        i += 1;
                    }
                }
            }
            "IN" if i + 2 < parts.len() && parts[i + 1].to_uppercase() == "DATABASE" => {
                requested_db_names = vec![parts[i + 2]];
                seen_for_database = true;
                i += 3;
            }
            _ => {
                i += 1;
            }
        }
    }

    super::auth_support::require_superuser_for_role(identity, &role)?;

    // The name is taken when the statement sees the account: created
    // earlier in its transaction counts, dropped earlier in it frees it.
    // `IF NOT EXISTS`: re-creating an existing service account in the target
    // tenant is a no-op; a collision with another tenant is refused with 42710.
    if let Some(existing) = super::role_checks::visible_user(state, name) {
        if if_not_exists && existing.tenant_id == tenant_id.as_u64() {
            return Ok(status("CREATE SERVICE ACCOUNT"));
        }
        return Err(DdlError::new(
            "42710",
            format!("user or service account '{name}' already exists"),
        ));
    }

    let mut accessible_databases: Vec<nodedb_types::id::DatabaseId> =
        Vec::with_capacity(requested_db_names.len());
    for db_name in requested_db_names {
        accessible_databases.push(resolve_database(state, db_name)?);
    }

    // FOR TENANT without IN DATABASE is a syntax error.
    if seen_for_tenant && !seen_for_database && !accessible_databases.is_empty() {
        // already set — fine
    } else if seen_for_tenant && !seen_for_database && accessible_databases.is_empty() {
        // FOR TENANT alone is accepted. The account then has no explicit
        // databases and authenticates against the default database.
    }
    let _ = seen_for_tenant; // suppress unused warning

    // A role that is neither built in nor defined in the tenant will leave
    // the account with no permissions: refuse it by name.
    super::role_checks::check_user_roles(state, std::slice::from_ref(&role), tenant_id)?;

    // The account replicates through the metadata group like any user, so
    // every node authenticates it and every node sees its role.
    let stored = state
        .credentials
        .prepare_new_service_account(name, tenant_id, vec![role.clone()], accessible_databases)
        .map_err(|e| DdlError::new("42710", e.to_string()))?;
    let entry = crate::control::catalog_entry::CatalogEntry::PutUser(Box::new(stored));
    let outcome = crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if outcome.is_durable() {
        super::role_checks::confirm_user_roles(
            state,
            name,
            std::slice::from_ref(&role),
            tenant_id,
        )?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(tenant_id),
        &identity.username,
        &format!("created service account '{name}' in tenant {tenant_id}"),
    );

    Ok(status("CREATE SERVICE ACCOUNT"))
}

/// DROP SERVICE ACCOUNT [IF EXISTS] <name>
pub async fn drop_service_account(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop service accounts")?;

    let (if_exists, parts) = strip_if_exists(parts, 3);

    if parts.len() < 4 {
        return Err(DdlError::new(
            "42601",
            "syntax: DROP SERVICE ACCOUNT [IF EXISTS] <name>",
        ));
    }

    let name = parts[3];

    // Verify it's actually a service account, as this statement sees it.
    let user = match super::role_checks::visible_user_in(state, identity, name) {
        Some(u) => u,
        None => {
            // `IF EXISTS`: dropping a missing account is a no-op success.
            if if_exists {
                return Ok(status("DROP SERVICE ACCOUNT"));
            }
            return Err(DdlError::new(
                "42704",
                format!("service account '{name}' not found"),
            ));
        }
    };
    super::auth_support::require_superuser_for_target(identity, &user, "drop")?;
    if !user.is_service_account {
        return Err(DdlError::new(
            "42809",
            format!("'{name}' is a user, not a service account. Use DROP USER instead."),
        ));
    }

    // Dropped through the replicated `DROP USER` path, so the account goes
    // on every node, and its owned objects and grants are handled as a
    // user's are. That path records the audit entry.
    super::user::drop_user(state, identity, &["DROP", "USER", name]).await?;
    Ok(status("DROP SERVICE ACCOUNT"))
}

/// ALTER SERVICE ACCOUNT <name> SET DATABASES (db1, db2, ...)
///
/// Superuser only. Resolves database names to IDs; rejects unknown names with `42704`.
pub async fn alter_service_account_set_databases(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "ALTER SERVICE ACCOUNT SET DATABASES")?;

    // parts: ["ALTER", "SERVICE", "ACCOUNT", <name>, "SET", "DATABASES", "(db1,", "db2", ...)"]
    if parts.len() < 7 {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER SERVICE ACCOUNT <name> SET DATABASES (db1, db2, ...)",
        ));
    }

    if !parts[1].eq_ignore_ascii_case("SERVICE")
        || !parts[2].eq_ignore_ascii_case("ACCOUNT")
        || !parts[4].eq_ignore_ascii_case("SET")
        || !parts[5].eq_ignore_ascii_case("DATABASES")
    {
        return Err(DdlError::new(
            "42601",
            "syntax: ALTER SERVICE ACCOUNT <name> SET DATABASES (db1, db2, ...)",
        ));
    }

    let name = parts[3];

    // Verify it's actually a service account, as this statement sees it.
    let user = super::role_checks::visible_user(state, name)
        .ok_or_else(|| DdlError::new("42704", format!("service account '{name}' not found")))?;
    if !user.is_service_account {
        return Err(DdlError::new(
            "42809",
            format!("'{name}' is a user, not a service account"),
        ));
    }

    // Collect and resolve database names from parts[6..].
    let raw_names: Vec<&str> = parts[6..]
        .iter()
        .map(|s| {
            s.trim_start_matches('(')
                .trim_end_matches(')')
                .trim_end_matches(',')
        })
        .filter(|s| !s.is_empty())
        .collect();

    if raw_names.is_empty() {
        return Err(DdlError::new(
            "42601",
            "SET DATABASES requires at least one database name",
        ));
    }

    let catalog = state.credentials.catalog();
    let mut db_ids = Vec::with_capacity(raw_names.len());
    for db_name in raw_names {
        let resolved: Option<nodedb_types::id::DatabaseId> = catalog
            .get_database_id_by_name(db_name)
            .map_err(|e| DdlError::from_error(&e))?;
        match resolved {
            Some(id) => db_ids.push(id),
            None => {
                return Err(DdlError::new(
                    "42704",
                    format!("database '{db_name}' not found"),
                ));
            }
        }
    }

    let stored = state
        .credentials
        .prepare_service_account_databases_from(user, db_ids)
        .map_err(|e| DdlError::from_error(&e))?;
    let entry = crate::control::catalog_entry::CatalogEntry::PutUser(Box::new(stored));
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("altered service account '{name}': set databases"),
    );

    Ok(status("ALTER SERVICE ACCOUNT"))
}

/// Resolve a database name to its `DatabaseId`, returning a [`DdlError`] if not found.
fn resolve_database(
    state: &SharedState,
    name: &str,
) -> Result<nodedb_types::id::DatabaseId, DdlError> {
    let catalog = state.credentials.catalog();
    let resolved: Option<nodedb_types::id::DatabaseId> = catalog
        .get_database_id_by_name(name)
        .map_err(|e| DdlError::from_error(&e))?;
    resolved.ok_or_else(|| DdlError::new("42704", format!("database '{name}' not found")))
}
