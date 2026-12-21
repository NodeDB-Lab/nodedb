// SPDX-License-Identifier: BUSL-1.1

//! Publish one round's cluster totals to every reader.
//!
//! The totals reach the lock-free store admission reads, the per-database
//! storage gauge and each tenant's storage usage. Tenant usage keys by tenant
//! alone, so each tenant reads its bytes summed over every database.

use crate::control::state::SharedState;

use super::shares::TenantTotals;

/// Publish `totals` as the cluster's stored bytes. `complete` marks a round
/// with a report from every active member.
///
/// A database the totals do not name reads zero. A tenant the prior round
/// named and this one does not drops to zero.
pub fn publish_cluster_totals(state: &SharedState, totals: TenantTotals, complete: bool) {
    let store = &state.cluster_storage_totals;
    let prior = store.publish(totals, complete);
    let current = store.snapshot();

    let registry = &state.database_metrics;
    for id in registry.database_ids() {
        registry.set_storage_bytes(id, current.by_database.get(&id).copied().unwrap_or(0));
    }

    let mut isolation = state.tenants.lock().unwrap_or_else(|p| p.into_inner());
    for (tenant_id, bytes) in &current.by_tenant {
        isolation.update_storage(*tenant_id, *bytes);
    }
    for tenant_id in prior.by_tenant.keys() {
        if !current.by_tenant.contains_key(tenant_id) {
            isolation.update_storage(*tenant_id, 0);
        }
    }
}

#[cfg(test)]
#[path = "publish_tests.rs"]
mod tests;
