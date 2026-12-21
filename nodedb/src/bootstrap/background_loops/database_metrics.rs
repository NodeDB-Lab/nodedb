// SPDX-License-Identifier: BUSL-1.1

//! Per-database metrics sampler: publishes gauges and counter deltas that
//! no hot path writes.
//!
//! It samples every `SAMPLE_PERIOD`. Stored bytes sample on their own loop,
//! so a slow core never delays these gauges.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use nodedb_types::DatabaseId;

use crate::control::metrics::connections::publish_connections;
use crate::control::metrics::histogram::HistogramSnapshot;
use crate::control::shutdown::{ShutdownPhase, spawn_loop};
use crate::control::state::SharedState;

/// Period between samples.
const SAMPLE_PERIOD: Duration = Duration::from_secs(5);

/// State carried between samples.
#[derive(Debug, Default)]
pub(crate) struct SamplerState {
    /// Cumulative maintenance lease seconds seen at the previous sample.
    lease_secs: HashMap<DatabaseId, f64>,
    /// WAL commit histogram counts at the previous sample.
    wal_commit: HashMap<DatabaseId, HistogramSnapshot>,
    /// What the published collection and tenant counts were read at.
    relations_counted: Option<RelationsCounted>,
}

/// The catalog generation and the database set of the last relation scan.
#[derive(Debug)]
struct RelationsCounted {
    generation: u64,
    databases: HashSet<DatabaseId>,
}

/// Publish one sample of every per-database gauge and counter delta.
///
/// Catalog errors skip that database, the rest still publish, and the first
/// error returns. The registry never loses an entry here.
pub(crate) fn sample_once(shared: &SharedState, prev: &mut SamplerState) -> crate::Result<()> {
    let registry = &shared.database_metrics;
    let ids = registry.database_ids();

    let memory: HashMap<DatabaseId, u64> = shared
        .governor
        .database_usage_snapshot()
        .into_iter()
        .map(|u| (u.database_id, u.allocated_bytes as u64))
        .collect();
    let depths = {
        let dispatcher = shared.dispatcher.lock().unwrap_or_else(|p| p.into_inner());
        dispatcher.database_queue_depths()
    };
    for &id in &ids {
        registry.set_memory_bytes(id, memory.get(&id).copied().unwrap_or(0));
        registry.set_bridge_queue_depth(id, depths.get(&id).copied().unwrap_or(0));
    }

    publish_connections(registry, shared);
    publish_wal_commit_p99(shared, &ids, prev);
    publish_lease_deltas(shared, prev);

    publish_relation_counts(shared, &ids, prev).map(|_| ())
}

/// Publish each database's collection and tenant counts. Returns whether it
/// read the catalog.
///
/// A count changes only when a collection or array row does, so the catalog
/// scan runs only when the catalog's generation moved or the database set
/// changed. The gauges keep their values between scans. A catalog error keeps
/// nothing cached, so the next tick scans again.
fn publish_relation_counts(
    shared: &SharedState,
    ids: &[DatabaseId],
    prev: &mut SamplerState,
) -> crate::Result<bool> {
    let registry = &shared.database_metrics;
    let catalog = shared.credentials.catalog();
    let generation = catalog.relations_generation();
    let databases: HashSet<DatabaseId> = ids.iter().copied().collect();
    if prev
        .relations_counted
        .as_ref()
        .is_some_and(|counted| counted.generation == generation && counted.databases == databases)
    {
        return Ok(false);
    }
    prev.relations_counted = None;
    let mut array_tenants: HashMap<DatabaseId, HashSet<u64>> = HashMap::new();
    for a in catalog.load_all_arrays()? {
        array_tenants
            .entry(a.array_id.database_id)
            .or_default()
            .insert(a.array_id.tenant_id.as_u64());
    }
    let mut first_error = None;
    for &id in ids {
        match catalog.load_all_collections(id) {
            Ok(collections) => {
                let active = collections.iter().filter(|c| c.is_active).count();
                let mut tenants: HashSet<u64> = collections.iter().map(|c| c.tenant_id).collect();
                if let Some(extra) = array_tenants.get(&id) {
                    tenants.extend(extra);
                }
                registry.set_collections(id, active as u64);
                registry.set_tenants(id, tenants.len() as u64);
            }
            Err(e) => {
                first_error.get_or_insert(e);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => {
            prev.relations_counted = Some(RelationsCounted {
                generation,
                databases,
            });
            Ok(true)
        }
    }
}

/// Publish the WAL commit P99 of the window since the previous sample.
///
/// Stored snapshots of databases no longer in the registry are dropped.
fn publish_wal_commit_p99(shared: &SharedState, ids: &[DatabaseId], prev: &mut SamplerState) {
    let mut current = HashMap::with_capacity(ids.len());
    for &id in ids {
        let Some(counters) = shared.database_metrics.get(id) else {
            continue;
        };
        let now = counters.wal_commit_latency.counts_snapshot();
        let p99 = match prev.wal_commit.get(&id) {
            Some(before) => now.since(before).percentile(0.99),
            None => now.percentile(0.99),
        };
        shared.database_metrics.set_wal_commit_p99_us(id, p99);
        current.insert(id, now);
    }
    prev.wal_commit = current;
}

/// Add the growth of each database's cumulative lease seconds to the registry.
///
/// A counter below its previous value was cleared, so it restarts from its
/// current value.
fn publish_lease_deltas(shared: &SharedState, prev: &mut SamplerState) {
    let snapshot = shared.maintenance_budget.cumulative_lease_secs_snapshot();
    let mut current = HashMap::with_capacity(snapshot.len());
    for (db, total) in snapshot {
        let before = prev.lease_secs.get(&db).copied().unwrap_or(0.0);
        let delta = if total >= before {
            total - before
        } else {
            total
        };
        if delta > 0.0 {
            shared
                .database_metrics
                .add_maintenance_lease_secs(db, delta);
        }
        current.insert(db, total);
    }
    prev.lease_secs = current;
}

/// Spawn the loop that samples per-database metrics every `SAMPLE_PERIOD`.
///
/// A sampling error logs a warning and the next tick retries.
pub(crate) fn spawn_database_metrics_sampler(shared: &Arc<SharedState>) {
    let state = Arc::clone(shared);
    spawn_loop(
        &shared.loop_registry,
        &shared.shutdown,
        "database_metrics_sampler",
        ShutdownPhase::DrainingControlPlane,
        move |mut shutdown| async move {
            let mut prev = SamplerState::default();
            let mut tick = tokio::time::interval(SAMPLE_PERIOD);
            loop {
                tokio::select! {
                    _ = shutdown.wait_cancelled() => break,
                    _ = tick.tick() => {
                        if let Err(error) = sample_once(&state, &mut prev) {
                            tracing::warn!(error = %error, "database metrics sample failed");
                        }
                    }
                }
            }
        },
    );
}

#[cfg(test)]
#[path = "database_metrics_tests.rs"]
mod tests;
