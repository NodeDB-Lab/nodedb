// SPDX-License-Identifier: BUSL-1.1

//! Plan-cache freshness lookup against the local `SystemCatalog`.

use crate::control::planner::descriptor_set::DescriptorStamp;
use crate::control::state::SharedState;
use nodedb_types::DatabaseId;

/// Look up the current descriptor version for `id` against the
/// local `SystemCatalog`. Used by the plan cache's freshness
/// check — a cached plan is only returned when every recorded
/// `(id, version)` still matches the current catalog.
///
/// `database_id` scopes the lookup to the session's current database so
/// a plan compiled in one database is not incorrectly reused in another.
///
/// Returns `None` if the descriptor has been dropped, the
/// catalog is unavailable, or the descriptor kind is not
/// tracked. Planning records `Collection` and `Array`
/// descriptors; other kinds do not land in the plan cache.
pub(super) fn current_descriptor_version(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    id: &nodedb_cluster::DescriptorId,
) -> Option<DescriptorStamp> {
    if id.tenant_id != tenant_id || id.database_id != database_id.as_u64() {
        return None;
    }
    let catalog = state.credentials.catalog();
    match id.kind {
        nodedb_cluster::DescriptorKind::Collection => catalog
            .get_collection(database_id, tenant_id, &id.name)
            .ok()
            .flatten()
            .filter(|c| c.is_active)
            .map(|c| DescriptorStamp::new(c.descriptor_version.max(1), c.incarnation)),
        nodedb_cluster::DescriptorKind::Index => Some(DescriptorStamp::version_only(
            catalog.collection_index_epoch(database_id.as_u64(), tenant_id, &id.name),
        )),
        nodedb_cluster::DescriptorKind::Array => state
            .array_catalog
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .lookup_by_name_in_database(
                nodedb_types::TenantId::new(tenant_id),
                database_id,
                &id.name,
            )
            .map(|entry| DescriptorStamp::new(entry.catalog_version(), entry.incarnation)),
        nodedb_cluster::DescriptorKind::Function => catalog
            .get_function_in_database(database_id, tenant_id, &id.name)
            .ok()
            .flatten()
            .map(|f| DescriptorStamp::version_only(f.descriptor_version.max(1))),
        _ => None,
    }
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
