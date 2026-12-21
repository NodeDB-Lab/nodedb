// SPDX-License-Identifier: BUSL-1.1

//! Apply streaming materialized-view catalog entries.

use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::{StoredOwner, SystemCatalog, catalog_err};
use crate::event::streaming_mv::StreamingMvDef;
use crate::types::DatabaseId;

pub fn put(definition: &StreamingMvDef, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_streaming_mv(definition).map_err(|e| {
        catalog_err(
            &format!(
                "put_streaming_materialized_view '{}' (database {}, tenant {})",
                definition.name,
                definition.database_id.as_u64(),
                definition.tenant_id
            ),
            e,
        )
    })?;
    super::owner::put(
        &StoredOwner {
            database_id: definition.database_id.as_u64(),
            object_type: object_type::STREAMING_MATERIALIZED_VIEW.to_string(),
            object_name: definition.name.clone(),
            tenant_id: definition.tenant_id,
            owner_username: definition.owner.clone(),
        },
        catalog,
    )
}

pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog.delete_streaming_mv(DatabaseId::new(database_id), tenant_id, name)?;
    super::owner::delete_parent_owner(
        object_type::STREAMING_MATERIALIZED_VIEW,
        database_id,
        tenant_id,
        name,
        catalog,
    )
}

#[cfg(test)]
#[path = "streaming_materialized_view_tests.rs"]
mod tests;
