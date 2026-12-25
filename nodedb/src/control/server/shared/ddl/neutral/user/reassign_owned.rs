// SPDX-License-Identifier: BUSL-1.1

//! Owner reassignment + grant sweep for `DROP USER`.
//!
//! Dropping a user that owns catalog objects, or that has grants made
//! *to* it, will leave dangling references behind:
//!
//! - every owned object's `StoredOwner` row (and its in-band `.owner`
//!   field) still names the deleted user — the boot integrity verifier
//!   flags each as `DanglingReference { from_kind: "owner" }`;
//! - every `StoredPermission` granted to the user still names it as
//!   `grantee` — flagged as `DanglingReference { from_kind:
//!   "permission" }`.
//!
//! Either class of dangling reference makes the boot catalog sanity
//! check reject startup with no repair path — a permanently unbootable
//! data directory. This module rewrites every owned object to the
//! tenant admin and revokes every grant made to the user *before* the
//! user row is removed. It is fail-closed: if any reassignment or
//! revoke fails the error propagates and the caller must NOT delete the
//! user (a partially-reassigned + deleted user is the very dangling-ref
//! bug this prevents).
//!
//! The per-kind reassignment match is exhaustive over every
//! owner-bearing object kind and carries no catch-all arm, so adding a
//! new owner-bearing kind is a compile error here until it is wired —
//! and an owner row whose `object_type` maps to no known kind is a hard
//! `DROP USER` error rather than a silently-skipped dangling reference.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::planner::wasm::store::attach_module;
use crate::control::security::catalog::{StoredOwner, SystemCatalog};
use crate::types::TenantId;

use super::super::super::result::DdlError;
use super::owner_kind::OwnerKind;

/// Plan catalog entries that reassign every object owned by `username` (within
/// `user_tenant`) to the tenant's validated ownership fallback and revoke every
/// grant made to the user. A fallback is required only when owned objects
/// exist. Returns `(entries, selected_fallback_admin)`.
pub(super) fn plan_reassign_owned_and_sweep_grants(
    catalog: &SystemCatalog,
    username: &str,
    user_tenant: TenantId,
) -> Result<(Vec<CatalogEntry>, Option<String>), DdlError> {
    let owned = catalog
        .owners_for_user(username, user_tenant.as_u64())
        .map_err(|e| DdlError::from_error_in_context("load owner rows", &e))?;
    let mut entries = Vec::new();
    let admin_name = if owned.is_empty() {
        None
    } else {
        let admin = catalog
            .resolve_ownership_fallback(user_tenant.as_u64(), username)
            .map_err(|e| DdlError::from_error_in_context("resolve ownership fallback", &e))?
            .ok_or_else(|| {
                DdlError::new(
                    "55000",
                    format!(
                        "cannot drop user '{username}': tenant {} has no active administrative \
                         principal available for ownership reassignment",
                        user_tenant.as_u64()
                    ),
                )
            })?;
        for owner in &owned {
            let kind = OwnerKind::from_object_type(&owner.object_type).ok_or_else(|| {
                DdlError::internal(format!(
                    "cannot reassign object of unknown owner type '{}' ('{}') owned by \
                     '{username}' — refusing to drop user to avoid a dangling owner reference",
                    owner.object_type, owner.object_name
                ))
            })?;
            entries.push(plan_reassign_one(catalog, kind, owner, &admin)?);
        }
        Some(admin)
    };

    plan_sweep_grants(catalog, username, &mut entries)?;
    Ok((entries, admin_name))
}

/// The entry that gives function `name` to `admin_name`. It carries a WASM
/// function's module, so it applies even when a concurrent replacement removed
/// the module from the catalog.
fn reowned_function(
    catalog: &SystemCatalog,
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
    admin_name: &str,
) -> Result<CatalogEntry, DdlError> {
    let kind = OwnerKind::Function.as_object_type();
    let mut function = catalog
        .get_function_in_database(database_id, tenant_id, name)
        .map_err(object_error("get", kind, name))?
        .ok_or_else(|| missing(kind, name))?;
    function.owner = admin_name.to_string();
    attach_module(&mut function, catalog).map_err(object_error(
        "load the module of",
        kind,
        name,
    ))?;
    Ok(CatalogEntry::PutFunction(Box::new(function)))
}

/// Build the `Put<Kind>` catalog entry that reassigns one owned object to
/// `admin_name`. Its apply rewrites the primary row, the `StoredOwner` row,
/// and the in-memory owner map on every node.
fn plan_reassign_one(
    catalog: &SystemCatalog,
    kind: OwnerKind,
    owner: &StoredOwner,
    admin_name: &str,
) -> Result<CatalogEntry, DdlError> {
    let database_id = owner.database_id;
    let tenant_id = owner.tenant_id;
    let name = owner.object_name.as_str();
    let object_type = kind.as_object_type();
    let entry = match kind {
        OwnerKind::Collection => {
            let database_id = nodedb_types::DatabaseId::new(database_id);
            let mut stored = catalog
                .get_collection(database_id, tenant_id, name)
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            stored.owner = admin_name.to_string();
            CatalogEntry::PutCollection(Box::new(stored))
        }
        OwnerKind::Function => {
            let database_id = nodedb_types::DatabaseId::new(database_id);
            reowned_function(catalog, database_id, tenant_id, name, admin_name)?
        }
        OwnerKind::Procedure => {
            let mut s = catalog
                .get_procedure_in_database(
                    nodedb_types::DatabaseId::new(database_id),
                    tenant_id,
                    name,
                )
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutProcedure(Box::new(s))
        }
        OwnerKind::Trigger => {
            let mut s = catalog
                .get_trigger_in_database(
                    nodedb_types::DatabaseId::new(database_id),
                    tenant_id,
                    name,
                )
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutTrigger(Box::new(s))
        }
        OwnerKind::MaterializedView => {
            let mut s = catalog
                .get_materialized_view(database_id, tenant_id, name)
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutMaterializedView(Box::new(s))
        }
        OwnerKind::StreamingMaterializedView => {
            let mut s = catalog
                .load_all_streaming_mvs()
                .map_err(|e| {
                    DdlError::from_error_in_context("load streaming materialized views", &e)
                })?
                .into_iter()
                .find(|mv| {
                    mv.database_id.as_u64() == database_id
                        && mv.tenant_id == tenant_id
                        && mv.name == name
                })
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutStreamingMaterializedView(Box::new(s))
        }
        OwnerKind::Sequence => {
            let mut s = catalog
                .get_sequence(database_id, tenant_id, name)
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutSequence(Box::new(s))
        }
        OwnerKind::Schedule => {
            // Schedules have no single-key getter; find within the tenant.
            let mut s = catalog
                .load_all_schedules()
                .map_err(|e| DdlError::from_error_in_context("load schedules", &e))?
                .into_iter()
                .find(|d| {
                    d.database_id == database_id && d.tenant_id == tenant_id && d.name == name
                })
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutSchedule(Box::new(s))
        }
        OwnerKind::ChangeStream => {
            let mut s = catalog
                .get_change_stream(crate::types::DatabaseId::new(database_id), tenant_id, name)
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            s.owner = admin_name.to_string();
            CatalogEntry::PutChangeStream(Box::new(s))
        }
        OwnerKind::ContinuousAggregate => {
            let mut stored = catalog
                .get_continuous_aggregate(database_id, tenant_id, name)
                .map_err(object_error("get", object_type, name))?
                .ok_or_else(|| missing(object_type, name))?;
            stored.owner = admin_name.to_string();
            CatalogEntry::PutContinuousAggregate(Box::new(stored))
        }
        OwnerKind::Index => {
            // Standalone owner row — the `StoredOwner` row is the whole
            // object, so there is no parent primary to re-propose.
            let stored = StoredOwner {
                database_id,
                object_type: object_type.to_string(),
                object_name: name.to_string(),
                tenant_id,
                owner_username: admin_name.to_string(),
            };
            CatalogEntry::PutOwner(Box::new(stored))
        }
    };
    Ok(entry)
}

/// Append a `DeletePermission` for every grant whose grantee is `username`, so
/// no `permission.grantee -> user` reference outlives the user row.
pub(super) fn plan_sweep_grants(
    catalog: &SystemCatalog,
    username: &str,
    entries: &mut Vec<CatalogEntry>,
) -> Result<(), DdlError> {
    let grantee = format!("user:{username}");
    let grants = catalog
        .load_all_permissions()
        .map_err(|e| DdlError::from_error_in_context("load permissions", &e))?;
    for grant in grants.into_iter().filter(|grant| grant.grantee == grantee) {
        entries.push(CatalogEntry::DeletePermission {
            target: grant.target,
            grantee: grantee.clone(),
            permission: grant.permission,
        });
    }
    Ok(())
}

/// The error for a failed catalog read or write of one owned object. It keeps
/// the SQLSTATE of the typed error and names the object before its message.
fn object_error<'a>(
    op: &'a str,
    object_type: &'a str,
    name: &'a str,
) -> impl FnOnce(crate::Error) -> DdlError + 'a {
    move |error| DdlError::from_error_in_context(&format!("{op} {object_type} '{name}'"), &error)
}

fn missing(object_type: &str, name: &str) -> DdlError {
    DdlError::internal(format!(
        "owned {object_type} '{name}' has an owner row but no primary record — \
         cannot reassign; refusing to drop user"
    ))
}

#[cfg(test)]
#[path = "reassign_owned_tests.rs"]
mod tests;
