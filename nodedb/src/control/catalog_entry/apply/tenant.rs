// SPDX-License-Identifier: BUSL-1.1

//! Apply tenant catalog entries to `SystemCatalog` redb.

use super::outcome::{ApplyOutcome, ApplyRefusal};
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::metadata::TenantAdminWrite;
use crate::control::security::catalog::{
    StoredCollection, StoredTenant, StoredUser, SystemCatalog, catalog_err,
};
use crate::types::DatabaseId;

pub fn put(stored: &StoredTenant, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_tenant(stored).map_err(|e| {
        catalog_err(
            &format!("put_tenant '{}' (tenant {})", stored.name, stored.tenant_id),
            e,
        )
    })
}

/// Apply a `PutTenantWithAdmin` entry.
///
/// Reports `ApplyOutcome::Unchanged` when both rows already exist unchanged,
/// and `ApplyOutcome::Refused` when another tenant/user already holds the ID,
/// name, or admin username so metadata apply never halts.
pub fn put_with_admin(
    tenant: &StoredTenant,
    admin: &StoredUser,
    catalog: &SystemCatalog,
) -> crate::Result<ApplyOutcome> {
    match catalog
        .try_put_tenant_with_admin(tenant, admin)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "put_tenant_with_admin '{}' (tenant {}, admin '{}')",
                    tenant.name, tenant.tenant_id, admin.username
                ),
                e,
            )
        })? {
        TenantAdminWrite::Written => Ok(ApplyOutcome::Applied),
        TenantAdminWrite::Unchanged => Ok(ApplyOutcome::Unchanged),
        TenantAdminWrite::Conflict { detail } => {
            tracing::warn!(
                tenant = %tenant.name,
                tenant_id = tenant.tenant_id,
                admin = %admin.username,
                %detail,
                "catalog_entry: tenant entry refused at log position"
            );
            Ok(ApplyOutcome::Refused(ApplyRefusal::CatalogConflict {
                detail,
            }))
        }
    }
}

/// Apply a `DeleteTenant` entry — remove the tenant row and its quota
/// rows in every database.
pub fn delete(tenant_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog
        .delete_tenant(tenant_id)
        .map_err(|e| catalog_err(&format!("delete_tenant (tenant {tenant_id})"), e))?;
    // A stale quota row keeps consuming the database's tenant ceiling.
    super::quota::purge_tenant_scope(tenant_id, catalog)
}

/// Apply `MoveTenantCutover`: atomically re-key all `collections` from
/// `source_db_id` to `target_db_id`, then delete each one from the source.
///
/// This is the single Raft proposal that makes the cutover phase of
/// `MOVE TENANT` atomic on every node. A per-collection failure raises: a
/// tenant split across two databases is divergence from the quorum.
pub fn move_cutover(
    tenant_id: u64,
    source_db_id: u64,
    target_db_id: u64,
    collections: &[StoredCollection],
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let src = DatabaseId::new(source_db_id);
    let tgt = DatabaseId::new(target_db_id);

    for coll in collections {
        // Write to target database.
        let mut target_coll = coll.clone();
        target_coll.database_id = tgt;
        // The cutover re-issued the rows as new writes in the row's mode.
        target_coll.storage_conversion = None;
        catalog.put_collection(tgt, &target_coll).map_err(|e| {
            catalog_err(
                &format!(
                    "move_cutover write of '{}' into target database {target_db_id} \
                     (tenant {tenant_id})",
                    coll.name
                ),
                e,
            )
        })?;
        super::owner::put_parent_owner(
            object_type::COLLECTION,
            tgt.as_u64(),
            coll.tenant_id,
            &coll.name,
            &coll.owner,
            catalog,
        )?;
        // Delete from source database using the collection's own tenant_id,
        // which is the actual storage key component.
        catalog
            .delete_collection(src, coll.tenant_id, &coll.name)
            .map_err(|e| {
                catalog_err(
                    &format!(
                        "move_cutover delete of '{}' from source database {source_db_id} \
                         (tenant {})",
                        coll.name, coll.tenant_id
                    ),
                    e,
                )
            })?;
        // Remove the stale source owner row so it does not outlive the
        // collection it was for — the primary row is already gone from
        // `src` above.
        super::owner::delete_parent_owner(
            object_type::COLLECTION,
            src.as_u64(),
            coll.tenant_id,
            &coll.name,
            catalog,
        )?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tenant_tests.rs"]
mod tests;
