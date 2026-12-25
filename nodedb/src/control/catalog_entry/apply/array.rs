// SPDX-License-Identifier: BUSL-1.1

//! Apply array catalog entries to `_system.arrays`.

use nodedb_array::types::ArrayId;

use crate::control::array_catalog::{ArrayCatalogEntry, persist};
use crate::control::security::catalog::{SystemCatalog, catalog_err};
use crate::control::security::permission::collection_target;
use crate::types::{DatabaseId, TenantId};

/// Apply `PutArray`: write the full stored definition.
pub fn put(entry: &ArrayCatalogEntry, catalog: &SystemCatalog) -> crate::Result<()> {
    persist::persist(catalog, entry).map_err(|e| {
        catalog_err(
            &format!(
                "put_array '{}' (database {}, tenant {})",
                entry.name,
                entry.array_id.database_id.as_u64(),
                entry.array_id.tenant_id.as_u64()
            ),
            e,
        )
    })
}

/// Apply `DeleteArray`: remove the row and its surrogate bindings in one
/// transaction, then the grants on the array. A move carries the bindings to
/// `moved_to` instead and leaves the grants.
pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    moved_to: Option<u64>,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let array_id =
        ArrayId::in_database(TenantId::new(tenant_id), DatabaseId::new(database_id), name);
    let removed = match moved_to {
        Some(to) => persist::move_with_surrogates(catalog, &array_id, DatabaseId::new(to)),
        None => persist::remove_with_surrogates(catalog, &array_id),
    };
    removed.map_err(|e| {
        catalog_err(
            &format!("delete_array '{name}' (database {database_id}, tenant {tenant_id})"),
            e,
        )
    })?;
    if moved_to.is_none() {
        // A grant row left behind opens a later array of the same name.
        catalog.delete_permissions_for_target(&collection_target(
            DatabaseId::new(database_id),
            TenantId::new(tenant_id),
            name,
        ))?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
