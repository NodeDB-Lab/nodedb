// SPDX-License-Identifier: BUSL-1.1

//! Distributed maintenance operations: ANALYZE/COMPACT/REINDEX across shards.
//!
//! These operations are dispatched to each shard leader independently.
//! Results are merged on the coordinator node. On a one-node cluster every
//! leader is this node, so they run on the local Data Plane.

use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::control::server::broadcast::typed_core_error;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::{DatabaseId, ReadConsistency, TenantId, TraceId, VShardId};
use nodedb_physical::physical_plan::MetaOp;

/// Budget for one background COMPACT / REINDEX pass.
///
/// Deliberately not `tuning.network.default_deadline_secs`: that bounds a
/// client statement, and a maintenance pass rewrites whole segments at
/// `Priority::Background`. Bounding it by a query deadline will abandon the
/// rewrite partway on every collection large enough to need it.
const MAINTENANCE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);

/// Run a maintenance operation (COMPACT/REINDEX) on every local Data Plane
/// core, and wait for each one.
///
/// The first core that refuses, drops its channel, or misses
/// [`MAINTENANCE_DEADLINE`] fails the call.
pub async fn dispatch_maintenance_to_all_cores(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    op: MetaOp,
) -> crate::Result<()> {
    let num_cores = state
        .dispatcher
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .num_cores();
    let deadline = std::time::Instant::now() + MAINTENANCE_DEADLINE;

    let mut receivers = Vec::with_capacity(num_cores);
    for core_id in 0..num_cores {
        let request_id = state.next_request_id();
        let request = Request {
            request_id,
            tenant_id,
            database_id,
            vshard_id: VShardId::new(core_id as u32),
            stream: crate::control::server::shared::session::connection_stream::current(),
            plan: PhysicalPlan::Meta(op.clone()),
            deadline,
            priority: Priority::Background,
            trace_id: TraceId::generate(),
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: crate::bridge::envelope::Admission::Exempt(
                crate::bridge::envelope::ExemptReason::AlreadyOrdered,
            ),
        };

        let rx = state.tracker.register(request_id);
        state
            .dispatcher
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .dispatch_to_core(core_id, request)?;
        receivers.push((core_id, request_id, rx));
    }

    for (core_id, request_id, mut rx) in receivers {
        let resp = match tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            rx.recv(),
        )
        .await
        {
            Ok(Some(resp)) => resp,
            Ok(None) => {
                return Err(crate::Error::Dispatch {
                    detail: format!("maintenance channel closed on core {core_id}"),
                });
            }
            Err(_) => return Err(crate::Error::DeadlineExceeded { request_id }),
        };
        if resp.status == Status::Error {
            return Err(typed_core_error(&resp));
        }
    }
    Ok(())
}

/// Merge per-shard column statistics into global statistics.
///
/// For distributed ANALYZE, each shard leader collects local stats.
/// The coordinator calls this to merge them:
/// - row_count: sum across shards
/// - null_count: sum across shards
/// - distinct_count: max across shards (HLL merge will be more accurate)
/// - min_value: min of all shard mins
/// - max_value: max of all shard maxes
pub fn merge_column_stats(
    shards: &[crate::control::security::catalog::column_stats::StoredColumnStats],
) -> Option<crate::control::security::catalog::column_stats::StoredColumnStats> {
    if shards.is_empty() {
        return None;
    }

    let first = &shards[0];
    let mut merged = first.clone();

    for shard in &shards[1..] {
        merged.row_count += shard.row_count;
        merged.null_count += shard.null_count;
        // Approximate: take max distinct count (HLL merge will be better).
        merged.distinct_count = merged.distinct_count.max(shard.distinct_count);

        // Merge min/max.
        match (&merged.min_value, &shard.min_value) {
            (Some(cur), Some(new)) if new < cur => {
                merged.min_value = shard.min_value.clone();
            }
            (None, Some(_)) => {
                merged.min_value = shard.min_value.clone();
            }
            _ => {}
        }

        match (&merged.max_value, &shard.max_value) {
            (Some(cur), Some(new)) if new > cur => {
                merged.max_value = shard.max_value.clone();
            }
            (None, Some(_)) => {
                merged.max_value = shard.max_value.clone();
            }
            _ => {}
        }
    }

    Some(merged)
}

#[cfg(test)]
#[path = "distributed_tests.rs"]
mod tests;
