// SPDX-License-Identifier: BUSL-1.1

//! The committed record behind each buffered entry.
//!
//! A buffered entry replaces or removes a whole record that its statement
//! read. COMMIT refuses the block when another commit changed or removed that
//! record since, so it never writes an old copy back.

use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::SystemCatalog;
use crate::control::server::shared::ddl::DdlError;
use crate::types::{DatabaseId, TenantId};

use super::ddl_buffer::{self, BufferedDdl};
use super::ddl_reversal::committed_before_image;

/// The committed record `entry` targets, encoded. `None` when there is none.
pub fn committed_target(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<Option<Vec<u8>>> {
    let prior = match entry {
        // It writes only when the name is still free, so a collection another
        // commit created since is kept, not replaced.
        CatalogEntry::PutCollectionIfAbsent(_) => return Ok(None),
        CatalogEntry::PutUser(stored) => user(catalog, &stored.username)?,
        CatalogEntry::DropUser { username } => user(catalog, username)?,
        CatalogEntry::PutRole(stored) => role(catalog, &stored.name)?,
        CatalogEntry::DeleteRole { name } => role(catalog, name)?,
        CatalogEntry::PutCustomType(stored) => catalog
            .get_custom_type(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutCustomType(Box::new(prior))),
        CatalogEntry::DeleteCustomType {
            database_id,
            tenant_id,
            name,
        } => catalog
            .get_custom_type(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutCustomType(Box::new(prior))),
        CatalogEntry::PutSynonymGroup(stored) => catalog
            .get_synonym_group(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutSynonymGroup(Box::new(prior))),
        CatalogEntry::DeleteSynonymGroup {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_synonym_group(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutSynonymGroup(Box::new(prior))),
        CatalogEntry::PutChangeStream(stored) => catalog
            .get_change_stream(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutChangeStream(Box::new(prior))),
        CatalogEntry::DeleteChangeStream {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_change_stream(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutChangeStream(Box::new(prior))),
        CatalogEntry::PutStreamingMaterializedView(stored) => catalog
            .get_streaming_mv(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutStreamingMaterializedView(Box::new(prior))),
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_streaming_mv(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutStreamingMaterializedView(Box::new(prior))),
        CatalogEntry::PutTenant(stored) => tenant(catalog, stored.tenant_id)?,
        CatalogEntry::DeleteTenant { tenant_id } => tenant(catalog, *tenant_id)?,
        CatalogEntry::PutDatabase(stored) => catalog
            .get_database(stored.id)?
            .map(|prior| CatalogEntry::PutDatabase(Box::new(prior))),
        CatalogEntry::DeleteDatabase { db_id, .. } => catalog
            .get_database(DatabaseId::new(*db_id))?
            .map(|prior| CatalogEntry::PutDatabase(Box::new(prior))),
        CatalogEntry::PutDatabaseQuota { db_id, .. }
        | CatalogEntry::DeleteDatabaseQuota { db_id } => catalog
            .get_database_quota(DatabaseId::new(*db_id))?
            .map(|record| CatalogEntry::PutDatabaseQuota {
                db_id: *db_id,
                record: Box::new(record),
            }),
        CatalogEntry::PutTenantQuota {
            db_id, tenant_id, ..
        }
        | CatalogEntry::DeleteTenantQuota { db_id, tenant_id } => catalog
            .get_tenant_quota(DatabaseId::new(*db_id), TenantId::new(*tenant_id))?
            .map(|record| CatalogEntry::PutTenantQuota {
                db_id: *db_id,
                tenant_id: *tenant_id,
                record: Box::new(record),
            }),
        CatalogEntry::PutTrigger(stored) => {
            // The trigger's collection is part of what the statement read: a
            // collection another commit dropped or recreated refuses it too.
            let mut image = committed_before_image(entry, catalog)?.unwrap_or_default();
            let parent = catalog.get_committed_collection(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
            )?;
            if let Some(parent) = parent.filter(|parent| parent.is_active) {
                image.extend(format!("{:?}", parent.incarnation).into_bytes());
            }
            return Ok(Some(image));
        }
        _ => return committed_before_image(entry, catalog),
    };
    prior.map(|prior| catalog_entry::encode(&prior)).transpose()
}

fn user(catalog: &SystemCatalog, username: &str) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .get_user(username)?
        .map(|prior| CatalogEntry::PutUser(Box::new(prior))))
}

fn role(catalog: &SystemCatalog, name: &str) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .load_all_roles()?
        .into_iter()
        .find(|role| role.name == name)
        .map(|prior| CatalogEntry::PutRole(Box::new(prior))))
}

fn tenant(catalog: &SystemCatalog, tenant_id: u64) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .load_all_tenants()?
        .into_iter()
        .find(|tenant| tenant.tenant_id == tenant_id)
        .map(|prior| CatalogEntry::PutTenant(Box::new(prior))))
}

/// Refuse the batch when a target changed after its statement.
pub fn check_unchanged(buffered: &[BufferedDdl], catalog: &SystemCatalog) -> crate::Result<()> {
    for item in buffered {
        let Some(seen) = &item.seen else { continue };
        let now = ddl_buffer::without_overlay(|| committed_target(&item.entry, catalog))?;
        if now != *seen {
            return Err(DdlError::new(
                "40001",
                "another transaction changed an object this transaction writes; \
                 retry the transaction",
            )
            .into());
        }
    }
    Ok(())
}
