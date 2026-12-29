// SPDX-License-Identifier: BUSL-1.1

//! Shared error/result constructors and tenant-reference resolution helpers
//! for the protocol-neutral tenant DDL handlers.
//!
//! `resolve_tenant_ref` and `tenant_exists` report errors as `DdlError`.

use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::super::result::{DdlError, DdlResult};

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
pub(super) fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Build a single-element command-tag result (`rows_affected: None`).
pub(super) fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Build an all-text [`ShapedRows`] result.
pub(super) fn text_rows(
    columns: Vec<String>,
    rows: Vec<serde_json::Map<String, serde_json::Value>>,
) -> Vec<DdlResult> {
    vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))]
}

/// Resolve a tenant reference token to a [`TenantId`], accepting either a
/// numeric id or a tenant name.
///
/// The numeric form is the legacy fast path and requires no catalog access;
/// any `u64`-parseable token returns `Ok(Some(TenantId::new(id)))` whether or
/// not that id currently exists. Resolving a token to an id does **not** assert
/// the tenant exists — callers must gate the operation through [`tenant_exists`]
/// so that an unknown numeric id and an unknown name behave identically (both
/// `42704`, or an `IF EXISTS` no-op). Skipping that check reintroduces the
/// id/name asymmetry where a bogus numeric id silently "succeeds".
///
/// A non-numeric token is treated as a tenant name and resolved via
/// `find_tenant_by_name`. Single-quoted names are unwrapped, mirroring the
/// AST `TenantSelector` behavior introduced for the CREATE/SHOW paths.
/// `Ok(None)` is returned if the name does not match any tenant, so the
/// caller can decide between `IF EXISTS` no-op success and an explicit
/// `42704` error.
///
/// Errors:
/// - `42601` — empty token (after quote stripping).
/// - a catalog read failure keeps its own SQLSTATE.
///
/// Used by `DROP TENANT`, `ALTER TENANT SET QUOTA`, and `PURGE TENANT` to
/// accept names in addition to numeric ids, parallel to the existing
/// `CREATE TENANT <name>` and `SHOW TENANT <name>` support.
pub(super) fn resolve_tenant_ref(
    state: &SharedState,
    token: &str,
) -> Result<Option<TenantId>, DdlError> {
    resolve_tenant_ref_in(state.credentials.catalog(), token)
}

/// Resolve a tenant reference token against an explicit [`SystemCatalog`].
pub(super) fn resolve_tenant_ref_in(
    catalog: &SystemCatalog,
    token: &str,
) -> Result<Option<TenantId>, DdlError> {
    // Numeric id fast path — legacy compatible.
    if let Ok(id) = token.parse::<u64>() {
        return Ok(Some(TenantId::new(id)));
    }
    // Name resolution via catalog.
    let name = token.trim_matches('\'');
    if name.is_empty() {
        return Err(ddl_err(
            "42601",
            "TENANT reference must be a numeric id or a tenant name",
        ));
    }
    Ok(catalog
        .find_tenant_by_name(name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .map(|stored| TenantId::new(stored.tenant_id)))
}

/// Whether `tenant_id` currently exists, consulting the redb catalog.
///
/// Shared by `DROP`, `ALTER`, and `PURGE TENANT` so existence is enforced the
/// same way for numeric ids and resolved names — see [`resolve_tenant_ref`].
pub(super) fn tenant_exists(state: &SharedState, tenant_id: TenantId) -> Result<bool, DdlError> {
    tenant_exists_in(state.credentials.catalog(), tenant_id)
}

/// Whether `tenant_id` exists in an explicit [`SystemCatalog`].
///
/// The built-in default tenant `0` is always treated as existing even though
/// it has no persisted row in `load_all_tenants()`, so its quota can be read
/// and updated. Destructive operations (`DROP`/`PURGE TENANT 0`) refuse it
/// explicitly.
pub(super) fn tenant_exists_in(
    catalog: &SystemCatalog,
    tenant_id: TenantId,
) -> Result<bool, DdlError> {
    if tenant_id == TenantId::new(0) {
        return Ok(true);
    }
    let present = catalog
        .load_all_tenants()
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .iter()
        .any(|t| t.tenant_id == tenant_id.as_u64());
    Ok(present)
}

/// Authorize a tenant-scoped quota/usage operation in `database` and resolve
/// `(db_id, tenant_id)`.
///
/// `Superuser` and `ClusterAdmin` may operate on any tenant (`3D000` if
/// `database` is missing, `42704` if `name` is missing). A `TenantAdmin` may
/// operate only on their own tenant; any foreign or unknown tenant name returns
/// an identical `42501` refusal before checking `database` so callers cannot
/// enumerate foreign tenants or databases.
pub(super) fn authorize_and_resolve_tenant_in_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database: &str,
    action: &str,
) -> Result<(DatabaseId, TenantId), DdlError> {
    let catalog = state.credentials.catalog();

    if identity.has_cluster_admin() {
        let db_id = catalog
            .get_database_id_by_name(database)
            .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
            .ok_or_else(|| ddl_err("3D000", format!("database '{database}' does not exist")))?;

        let tenants = catalog
            .load_all_tenants()
            .map_err(|e| DdlError::from_error_in_context("tenant load failed", &e))?;
        let tenant_id = if name == "0" {
            TenantId::new(0)
        } else {
            tenants
                .iter()
                .find(|t| t.name == name)
                .map(|t| TenantId::new(t.tenant_id))
                .ok_or_else(|| ddl_err("42704", format!("tenant '{name}' does not exist")))?
        };

        return Ok((db_id, tenant_id));
    }

    if !identity.has_role(&Role::TenantAdmin) {
        let msg = format!(
            "permission denied: only superuser, cluster_admin, or own tenant_admin can {action}"
        );
        state.audit_record(
            AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            &identity.username,
            &msg,
        );
        return Err(ddl_err("42501", msg));
    }

    let tenants = catalog
        .load_all_tenants()
        .map_err(|e| DdlError::from_error_in_context("tenant load failed", &e))?;
    let matches_own = (identity.tenant_id == TenantId::new(0) && name == "0")
        || tenants
            .iter()
            .any(|t| t.tenant_id == identity.tenant_id.as_u64() && t.name == name);
    if !matches_own {
        let msg = format!(
            "permission denied: only superuser or cluster_admin can {action} for another tenant"
        );
        state.audit_record(
            AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            &identity.username,
            &msg,
        );
        return Err(ddl_err("42501", msg));
    }

    let db_id = catalog
        .get_database_id_by_name(database)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
        .ok_or_else(|| ddl_err("3D000", format!("database '{database}' does not exist")))?;

    Ok((db_id, identity.tenant_id))
}
