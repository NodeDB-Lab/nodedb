// SPDX-License-Identifier: BUSL-1.1

//! Shared error constructor for the protocol-neutral DSL handlers.

use super::super::super::result::DdlError;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
///
/// The SQLSTATE and message reach the client unchanged.
pub(super) fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Reject `CREATE VECTOR INDEX` / `CREATE SEARCH INDEX` on `timeseries`
/// collections and `array` targets, neither of which builds vector or
/// full-text indexes.
pub(super) fn ensure_index_target_supported(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    context: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    if let Some(coll) = catalog
        .get_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error_in_context(context, &e))?
        && matches!(
            coll.collection_type,
            nodedb_types::CollectionType::Columnar(
                nodedb_types::ColumnarProfile::Timeseries { .. }
            )
        )
    {
        return Err(ddl_err(
            "0A000",
            format!("{context}: timeseries collection '{collection}' does not support this index"),
        ));
    }
    if catalog
        .get_array_in_database(tenant_id, database_id, collection)
        .map_err(|e| DdlError::from_error_in_context(context, &e))?
        .is_some()
    {
        return Err(ddl_err(
            "0A000",
            format!("{context}: array '{collection}' does not support this index"),
        ));
    }
    Ok(())
}

/// Whether `collection` is configured with `primary = 'vector'`.
pub(super) fn is_vector_primary_target(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    context: &str,
) -> Result<bool, DdlError> {
    let coll = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error_in_context(context, &e))?;
    Ok(coll.is_some_and(|c| c.vector_primary.is_some()))
}
