// SPDX-License-Identifier: BUSL-1.1

//! Collection-GC sweeper loop.
//!
//! One long-lived Tokio task per node. On each eval tick (default 60s)
//! it loads every soft-deleted collection from the local catalog and,
//! for those past their retention window, proposes
//! `CatalogEntry::PurgeCollection` through the normal metadata-raft
//! path. The post_apply async dispatch does the rest (per-node
//! tombstone persist + WAL append + quiesce + Data Plane reclaim).
//!
//! Runs everywhere — proposing is idempotent (the leader accepts,
//! followers' proposals forward or race-lose with no harm).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::state::SharedState;

use super::policy::{PurgeDecision, resolve_retention};

/// Owning handle for the sweeper task. Dropping it drops the task's
/// `JoinHandle`; callers that need to shut down cleanly should hold
/// this and `.abort()` explicitly.
#[derive(Debug)]
pub struct CollectionGcSweeper {
    pub handle: JoinHandle<()>,
}

/// Spawn the sweeper on the Tokio runtime.
///
/// Reads retention + sweep-interval from `shared.retention_settings`
/// on every tick so `ALTER SYSTEM SET deactivated_collection_retention_days`
/// takes effect without a restart.
pub fn spawn_collection_gc(shared: Arc<SharedState>) -> CollectionGcSweeper {
    let handle = tokio::spawn(async move { run_loop(shared).await });
    CollectionGcSweeper { handle }
}

fn load_settings(shared: &SharedState) -> (Duration, Duration, u32) {
    let guard = shared
        .retention_settings
        .read()
        .unwrap_or_else(|p| p.into_inner());
    (
        guard.sweep_interval(),
        guard.retention_window(),
        guard.deactivated_collection_retention_days,
    )
}

async fn run_loop(shared: Arc<SharedState>) {
    let (initial_interval, _, initial_days) = load_settings(&shared);
    info!(
        sweep_interval_secs = initial_interval.as_secs(),
        retention_days = initial_days,
        "collection-gc sweeper started"
    );

    tokio::time::sleep(initial_interval).await;

    loop {
        // Reload every tick so `ALTER SYSTEM SET ...` propagates
        // without a restart. `retention` is the *system-wide default*;
        // per-tenant overrides are resolved inside `sweep_once` via
        // `effective_retention_for_tenant`.
        let (interval, retention, _) = load_settings(&shared);
        if let Err(e) = sweep_once(&shared, retention).await {
            warn!(error = %e, "collection-gc sweep failed; will retry next tick");
        }
        super::purge_log_prune::propose_purge_log_prune(&shared).await;
        tokio::time::sleep(interval).await;
    }
}

/// Resolve the effective retention window for a single tenant.
///
/// Precedence:
/// 1. Per-tenant override on the tenant's `TenantQuota`
///    (`deactivated_collection_retention_days = Some(n)`) — set via
///    `ALTER TENANT <id> SET QUOTA deactivated_collection_retention_days = <n>`.
/// 2. System-wide default (`fallback`).
///
/// `None` on the quota field means "inherit the system default".
fn effective_retention_for_tenant(
    shared: &SharedState,
    tenant_id: u64,
    fallback: Duration,
) -> Duration {
    let tenants = match shared.tenants.lock() {
        Ok(t) => t,
        Err(p) => p.into_inner(),
    };
    let quota = tenants.quota(crate::types::TenantId::new(tenant_id));
    match quota.deactivated_collection_retention_days {
        Some(days) => Duration::from_secs(u64::from(days) * 24 * 60 * 60),
        None => fallback,
    }
}

/// Adopt `now_ns` as the drop time for a collection deactivated before
/// `deactivated_at_ns` existed (or otherwise stamped with the `0`
/// sentinel), so its retention window starts from first observation
/// instead of never elapsing.
///
/// Proposes a conditional `CatalogEntry::AdoptDeactivationTime` checked at
/// Raft apply (`!is_active && deactivated_at_ns == 0` with matching collection
/// incarnation) so a concurrent `UNDROP` or `CREATE` is never overwritten.
async fn adopt_deactivation_time(
    shared: &SharedState,
    coll: &crate::control::security::catalog::StoredCollection,
    now_ns: u64,
) {
    let entry = CatalogEntry::AdoptDeactivationTime {
        database_id: coll.database_id.as_u64(),
        tenant_id: coll.tenant_id,
        name: coll.name.clone(),
        target_incarnation: coll.incarnation,
        target_descriptor_version: coll.descriptor_version,
        target_hlc: coll.modification_hlc,
        deactivated_at_ns: now_ns,
    };
    match crate::control::metadata_proposer::propose_catalog_entry_async(shared, &entry).await {
        Ok(_) => {
            debug!(
                tenant = coll.tenant_id,
                collection = %coll.name,
                deactivated_at_ns = now_ns,
                "collection-gc: adopted deactivation time for pre-upgrade drop"
            );
        }
        Err(e) => {
            debug!(
                tenant = coll.tenant_id,
                collection = %coll.name,
                error = %e,
                "collection-gc: adopt-deactivation-time propose failed (expected on follower)"
            );
        }
    }
}

/// Single sweep pass. Public for testability — callers can drive the
/// sweeper synchronously in tests without waiting on the interval.
pub async fn sweep_once(shared: &SharedState, retention: Duration) -> crate::Result<()> {
    let catalog = shared.credentials.catalog();

    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);

    let dropped: Vec<_> = catalog
        .load_all_collections_across_databases()?
        .into_iter()
        .filter(|collection| !collection.is_active)
        // A read-only mirror purges a collection when its source's purge
        // arrives through the log. Its retention clock starts at PROMOTE.
        .filter(|collection| !shared.mirror.fence.is_read_only(collection.database_id))
        .collect();

    // Refresh the pending-purge gauge every pass, even when empty —
    // tenants whose pending count just went to zero need the gauge
    // to zero out, not stay pinned at the previous value.
    if let Some(metrics) = shared.system_metrics.as_ref() {
        let mut pending: HashMap<u64, u64> = HashMap::new();
        for coll in &dropped {
            *pending.entry(coll.tenant_id).or_insert(0) += 1;
        }
        metrics.purge.set_pending_by_tenant(pending);
    }

    if dropped.is_empty() {
        return Ok(());
    }

    let mut proposed = 0usize;
    let mut waiting = 0usize;
    for coll in &dropped {
        let effective = effective_retention_for_tenant(shared, coll.tenant_id, retention);
        match resolve_retention(coll, now_ns, effective) {
            PurgeDecision::Purge => {
                let entry = CatalogEntry::PurgeCollection {
                    database_id: coll.database_id.as_u64(),
                    tenant_id: coll.tenant_id,
                    name: coll.name.clone(),
                    // Frozen by the proposer's stamp.
                    target_descriptor_version: 0,
                    target_hlc: nodedb_types::Hlc::ZERO,
                };
                match crate::control::metadata_proposer::propose_catalog_entry_async(shared, &entry)
                    .await
                {
                    Ok(_) => {
                        proposed += 1;
                        debug!(
                            tenant = coll.tenant_id,
                            collection = %coll.name,
                            "collection-gc: proposed PurgeCollection"
                        );
                    }
                    Err(e) => {
                        // Likely not-leader on this node — that's fine;
                        // the leader's own sweeper will handle it. Log
                        // at debug, not warn, to avoid alerting on
                        // expected behavior.
                        debug!(
                            tenant = coll.tenant_id,
                            collection = %coll.name,
                            error = %e,
                            "collection-gc: propose failed (expected on follower)"
                        );
                    }
                }
            }
            PurgeDecision::Wait { .. } => waiting += 1,
            PurgeDecision::NotDeactivated => {}
            PurgeDecision::AdoptDeactivationTime => {
                adopt_deactivation_time(shared, coll, now_ns).await;
            }
        }
    }

    if proposed > 0 || waiting > 0 {
        info!(
            proposed,
            waiting,
            total = dropped.len(),
            "collection-gc sweep complete"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::cluster::test_one_node::boot;
    use crate::control::metadata_proposer::propose_catalog_entry_async;
    use crate::control::security::catalog::StoredCollection;
    use nodedb_types::DatabaseId;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn adopt_deactivation_time_never_overwrites_concurrent_undrop() {
        let cluster = boot().await;
        let state = std::sync::Arc::clone(&cluster.state);
        let catalog = state.credentials.catalog();

        let mut coll = StoredCollection::new(1, "legacy_drop", "nodedb");
        coll.is_active = false;
        coll.deactivated_at_ns = 0;
        propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(coll)))
            .await
            .expect("seed dropped collection");

        let stale_snapshot = catalog
            .get_collection(DatabaseId::DEFAULT, 1, "legacy_drop")
            .expect("read snapshot")
            .expect("collection exists");
        assert!(!stale_snapshot.is_active);
        assert_eq!(stale_snapshot.deactivated_at_ns, 0);

        // Concurrent UNDROP activates the collection before the sweeper adopts.
        let mut undropped = stale_snapshot.clone();
        undropped.is_active = true;
        propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(undropped)))
            .await
            .expect("undrop collection");

        // Stale sweeper proposal runs against Raft and must refuse harmlessly.
        adopt_deactivation_time(&state, &stale_snapshot, 123_456).await;

        let current = catalog
            .get_collection(DatabaseId::DEFAULT, 1, "legacy_drop")
            .expect("read live collection")
            .expect("collection exists");
        assert!(
            current.is_active,
            "stale adopt_deactivation_time must not revert concurrent UNDROP"
        );
        assert_eq!(current.deactivated_at_ns, 0);

        // When still inactive with deactivated_at_ns == 0, sweep_once adopts a non-zero time.
        let mut drop_again = StoredCollection::new(1, "adopt_target", "nodedb");
        drop_again.is_active = false;
        drop_again.deactivated_at_ns = 0;
        propose_catalog_entry_async(&state, &CatalogEntry::PutCollection(Box::new(drop_again)))
            .await
            .expect("seed adopt_target");

        sweep_once(&state, Duration::from_secs(3600))
            .await
            .expect("sweep_once succeeds");
        let adopted = catalog
            .get_collection(DatabaseId::DEFAULT, 1, "adopt_target")
            .expect("read adopted")
            .expect("adopt_target exists");
        assert!(!adopted.is_active);
        assert_ne!(adopted.deactivated_at_ns, 0);

        cluster.shutdown().await;
    }
}
