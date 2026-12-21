// SPDX-License-Identifier: BUSL-1.1

//! Post-apply side effects for resource-quota catalog entries.
//!
//! Pushes the applied record into the live enforcement components on every
//! node: the admission registry's connection cap, the memory governor's byte
//! ceiling, (database scope only) the maintenance CPU budget, and (tenant
//! scope only) the tenant isolation view. A zero dimension clears the
//! corresponding cap. A database quota also sets the storage limit gauge in
//! the database metrics registry.
//!
//! A database or tenant drop releases the caps of that scope on every node.
//! A database drop also removes the metrics entry.
//! The matching row deletion is durable state and lives in apply.

use nodedb_types::{DatabaseId, QuotaRecord, TenantId};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::tenant::TenantQuota;
use crate::control::state::SharedState;

/// Apply a database or tenant quota entry to this node's enforcement state.
pub fn apply_sync(entry: &CatalogEntry, shared: &SharedState) {
    match entry {
        CatalogEntry::PutDatabaseQuota { db_id, record } => {
            put_database(DatabaseId::new(*db_id), record, shared);
        }
        CatalogEntry::DeleteDatabaseQuota { db_id } => {
            delete_database(DatabaseId::new(*db_id), shared);
        }
        CatalogEntry::PutTenantQuota {
            db_id,
            tenant_id,
            record,
        } => put_tenant(
            DatabaseId::new(*db_id),
            TenantId::new(*tenant_id),
            record,
            shared,
        ),
        CatalogEntry::DeleteTenantQuota { db_id, tenant_id } => {
            delete_tenant(DatabaseId::new(*db_id), TenantId::new(*tenant_id), shared);
        }
        _ => {}
    }
}

/// Install a database quota into live enforcement.
///
/// Creates the metrics entry first, so a quota that applies before the
/// database descriptor still records its storage limit.
pub fn put_database(db_id: DatabaseId, record: &QuotaRecord, shared: &SharedState) {
    shared.database_metrics.ensure_database(db_id);
    install_database_caps(db_id, record, shared);
}

/// Point live enforcement and the storage limit gauge at `record`.
/// The gauge write is a no-op when the database has no metrics entry.
fn install_database_caps(db_id: DatabaseId, record: &QuotaRecord, shared: &SharedState) {
    shared
        .database_metrics
        .set_storage_limit(db_id, record.max_storage_bytes);
    shared
        .maintenance_budget
        .set_cap(db_id, record.maintenance_cpu_pct);
    if record.max_memory_bytes > 0 {
        shared
            .governor
            .set_database_budget(db_id, record.max_memory_bytes as usize);
    } else {
        shared.governor.clear_database_budget(db_id);
    }
    // `max_connections == 0` clears the cap inside the registry.
    shared
        .admission_registry
        .set_database_limit(db_id, record.max_connections);
}

/// Drop a database quota from live enforcement, restoring defaults.
///
/// Never creates a metrics entry, so a dropped database stays absent.
pub fn delete_database(db_id: DatabaseId, shared: &SharedState) {
    install_database_caps(db_id, &QuotaRecord::DEFAULT, shared);
}

/// Install a tenant quota into live enforcement.
///
/// The record drives three consumers: the admission registry's connection cap,
/// the memory governor's byte ceiling, and the tenant isolation view that the
/// planner, the graph depth gate, and the collection-GC sweeper read.
pub fn put_tenant(
    db_id: DatabaseId,
    tenant_id: TenantId,
    record: &QuotaRecord,
    shared: &SharedState,
) {
    set_tenant_caps(db_id, tenant_id, record, shared);
    let mut tenants = match shared.tenants.lock() {
        Ok(t) => t,
        Err(p) => p.into_inner(),
    };
    tenants.set_quota(tenant_id, TenantQuota::from(record));
}

/// Drop a tenant quota from live enforcement, restoring defaults.
pub fn delete_tenant(db_id: DatabaseId, tenant_id: TenantId, shared: &SharedState) {
    set_tenant_caps(db_id, tenant_id, &QuotaRecord::DEFAULT, shared);
    let mut tenants = match shared.tenants.lock() {
        Ok(t) => t,
        Err(p) => p.into_inner(),
    };
    tenants.clear_quota(tenant_id);
}

/// Point the admission registry, memory governor, and spill quota tracker at `record`.
fn set_tenant_caps(
    db_id: DatabaseId,
    tenant_id: TenantId,
    record: &QuotaRecord,
    shared: &SharedState,
) {
    shared
        .admission_registry
        .set_tenant_limit(db_id, tenant_id, record.max_connections);
    if record.max_memory_bytes > 0 {
        shared
            .governor
            .set_tenant_budget(db_id, tenant_id, record.max_memory_bytes as usize);
    } else {
        shared.governor.clear_tenant_budget(db_id, tenant_id);
    }
    shared
        .spill_quota
        .set_tenant_limit(tenant_id, record.max_spill_bytes);
}

/// Release a dropped database's live caps, its tenants' caps included, and
/// its metrics entry. Row deletion belongs to apply; this frees memory only.
pub fn release_database_scope(db_id: DatabaseId, shared: &SharedState) {
    shared.database_metrics.remove_database(db_id);
    shared.maintenance_budget.clear_database(db_id);
    shared.admission_registry.clear_database_scope(db_id);
    shared.governor.clear_database_scope(db_id);
}

/// Release a dropped tenant's live caps in every database.
/// Row deletion belongs to apply; this frees in-memory enforcement only.
pub fn release_tenant_scope(tenant_id: TenantId, shared: &SharedState) {
    shared.admission_registry.clear_tenant_scope(tenant_id);
    shared.governor.clear_tenant_scope(tenant_id);
    shared.spill_quota.remove_tenant_limit(tenant_id);
}

#[cfg(test)]
#[path = "quota_tests.rs"]
mod tests;
