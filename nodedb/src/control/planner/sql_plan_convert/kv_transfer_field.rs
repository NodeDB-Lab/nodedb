// SPDX-License-Identifier: BUSL-1.1

//! The declared type of the field a KV `TRANSFER` moves.

use std::sync::Arc;

use nodedb_sql::SqlCatalog;
use nodedb_sql::types::{CollectionInfo, EngineType};
use nodedb_sql::types_expr::SqlDataType;

use crate::control::planner::catalog_adapter::OriginCatalog;
use crate::control::planner::plan_error_map::map_plan_error;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// What the catalog says about the collection a `TRANSFER` moves a field in.
pub(crate) struct KvTransferTarget {
    /// The catalog holds the collection under an engine other than key-value.
    pub not_kv: bool,
    /// The catalog declares the field as `DECIMAL`, with or without a typmod.
    pub decimal_field: bool,
}

/// The engine and the field type of `collection`, from one catalog read.
///
/// A raw collection, an undeclared field, and a collection the catalog does
/// not hold are not `DECIMAL`, and a name the catalog does not hold is not a
/// non-key-value collection.
pub(crate) fn kv_transfer_target(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
    field: &str,
) -> crate::Result<KvTransferTarget> {
    let info = collection_info(state, tenant_id, database_id, collection)?;
    Ok(KvTransferTarget {
        not_kv: info
            .as_ref()
            .is_some_and(|info| info.engine != EngineType::KeyValue),
        decimal_field: info.is_some_and(|info| {
            info.columns.iter().any(|column| {
                column.name == field && matches!(column.data_type, SqlDataType::Decimal(_))
            })
        }),
    })
}

/// Whether the catalog holds `collection` under an engine other than
/// key-value. A name the catalog does not hold is not.
pub(crate) fn kv_transfer_target_is_not_kv(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
) -> crate::Result<bool> {
    let info = collection_info(state, tenant_id, database_id, collection)?;
    Ok(info.is_some_and(|info| info.engine != EngineType::KeyValue))
}

/// The catalog entry of `collection`.
fn collection_info(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
) -> crate::Result<Option<CollectionInfo>> {
    let catalog = OriginCatalog::new(
        Arc::clone(&state.credentials),
        state.array_catalog.clone(),
        tenant_id.as_u64(),
        database_id,
        Some(Arc::clone(&state.retention_policy_registry)),
    )
    .with_sequence_registry(Arc::clone(&state.sequence_registry));
    catalog
        .get_collection(database_id, collection)
        .map_err(|e| map_plan_error(e.into(), tenant_id))
}
