// SPDX-License-Identifier: BUSL-1.1

//! The one storage-quota decision every write gate calls.
//!
//! A write that can add bytes is refused once the cluster total of its
//! database or tenant reaches the matching `max_storage_bytes`. A write that
//! frees space or adds none always passes, so an over-limit database can
//! shrink.
//!
//! Gates: the write funnel for a write with no replicated form, the leader
//! proposal gate for every replicated entry, and the Calvin submit for a
//! cross-shard transaction.
//!
//! Enforcement is soft. Before the first complete total the gate admits,
//! because a total missing a peer's report understates usage. After that, the
//! total lags the stored bytes by one sample period plus the peer timeout.
//! A burst can overshoot the limit by the writes of that window.

use crate::control::metrics::ClusterStorageTotals;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};

/// Refuse a write of `source` that adds bytes to a database or tenant at its
/// storage limit. `adds_storage` runs only once a limit is reached, so a
/// write under its limits never classifies its plan.
pub(crate) fn check_storage_quota(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    source: EventSource,
    adds_storage: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    let totals = &state.cluster_storage_totals;
    if !totals.has_total() || !source_is_gated(source) {
        return Ok(());
    }
    let database_limit = state.database_metrics.storage_limit(database_id);
    let tenant_limit = state
        .tenants
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .quota(tenant_id)
        .max_storage_bytes;
    decide(
        totals,
        &Limits {
            database_id,
            database_limit,
            tenant_id,
            tenant_limit,
        },
        source,
        adds_storage,
    )
}

/// The database and tenant a write counts against, with their limits.
/// A limit of zero is unlimited.
struct Limits {
    database_id: DatabaseId,
    database_limit: u64,
    tenant_id: TenantId,
    tenant_limit: u64,
}

/// Whether writes of `source` pass the storage gate.
///
/// A follower apply replays an entry its leader already admitted. A restore
/// reinstates a backup the operator chose, so the limit does not refuse it.
fn source_is_gated(source: EventSource) -> bool {
    match source {
        EventSource::User
        | EventSource::Trigger
        | EventSource::CrdtSync
        | EventSource::Deferred
        | EventSource::ImplicitClient => true,
        EventSource::RaftFollower | EventSource::Restore | EventSource::InternalSink => false,
    }
}

/// Admit or refuse one write against the cluster totals. Before the first
/// complete total every write passes.
fn decide(
    totals: &ClusterStorageTotals,
    limits: &Limits,
    source: EventSource,
    adds_storage: impl FnOnce() -> crate::Result<bool>,
) -> crate::Result<()> {
    if !totals.has_total() || !source_is_gated(source) {
        return Ok(());
    }
    let database_bytes = totals.database_bytes(limits.database_id);
    let tenant_bytes = totals.tenant_bytes(limits.tenant_id);
    let refusal = if limits.database_limit > 0 && database_bytes >= limits.database_limit {
        crate::Error::StorageQuotaExceeded {
            scope: format!("database {}", limits.database_id.as_u64()),
            used: database_bytes,
            limit: limits.database_limit,
        }
    } else if limits.tenant_limit > 0 && tenant_bytes >= limits.tenant_limit {
        crate::Error::StorageQuotaExceeded {
            scope: format!("tenant {}", limits.tenant_id.as_u64()),
            used: tenant_bytes,
            limit: limits.tenant_limit,
        }
    } else {
        return Ok(());
    };
    if adds_storage()? {
        Err(refusal)
    } else {
        Ok(())
    }
}

#[cfg(test)]
#[path = "storage_quota_tests.rs"]
mod tests;
