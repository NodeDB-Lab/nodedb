// SPDX-License-Identifier: BUSL-1.1

//! Apply ContinuousAggregate catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::{StoredContinuousAggregate, SystemCatalog, catalog_err};

pub fn put(stored: &StoredContinuousAggregate, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_continuous_aggregate(stored).map_err(|e| {
        catalog_err(
            &format!(
                "put_continuous_aggregate '{}' (database {}, tenant {})",
                stored.name, stored.database_id, stored.tenant_id
            ),
            e,
        )
    })?;
    super::owner::put_parent_owner(
        object_type::CONTINUOUS_AGGREGATE,
        stored.database_id,
        stored.tenant_id,
        &stored.name,
        &stored.owner,
        catalog,
    )
}

pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_continuous_aggregate(database_id, tenant_id, name)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "delete_continuous_aggregate '{name}' \
                     (database {database_id}, tenant {tenant_id})"
                ),
                e,
            )
        })?;
    super::owner::delete_parent_owner(
        object_type::CONTINUOUS_AGGREGATE,
        database_id,
        tenant_id,
        name,
        catalog,
    )
}

#[cfg(test)]
#[path = "continuous_aggregate_tests.rs"]
mod tests;
