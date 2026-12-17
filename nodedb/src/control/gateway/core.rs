// SPDX-License-Identifier: BUSL-1.1

//! Gateway — the single entry point for executing a `PhysicalPlan` against
//! the cluster.
//!
//! The gateway:
//! 1. Computes a [`GatewayVersionSet`] from the plan (collection → descriptor
//!    version mapping).
//! 2. Routes the plan via [`route_plan`] to `Local` or `Remote` task routes.
//! 3. Dispatches each route (local SPSC or `ExecuteRequest` RPC) with typed
//!    `NotLeader` retry until the statement deadline.
//! 4. Handles `RetryableSchemaChanged` (descriptor cache miss) by fetching a
//!    fresh lease and re-planning once.
//! 5. Fuses multiple vShard payloads for broadcast scans.
//! 6. Returns `Vec<Vec<u8>>` payloads to the caller.
//!
//! The `execute_sql` entry point additionally checks the gateway-level
//! [`PlanCache`] keyed on `(sql_text_hash, placeholder_types_hash,
//! DescriptorVersionSet)` before calling the planner.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::SystemTime;

use tracing::{Instrument, debug, info_span};

use crate::Error;
use crate::control::server::shared::clone_write::CloneCheckedTask;
use crate::control::state::SharedState;
use crate::control::trace_export::EmitSpanParams;
use crate::types::{DatabaseId, Lsn, TenantId, TraceId, TxnId, VShardId};
use nodedb_physical::physical_plan::PhysicalPlan;

use super::dispatcher::{DispatchRouteParams, dispatch_route};
use super::fuser::fuse_payloads;
use super::key_extractor::UnwiredKeyExtractor;
use super::live_leaders::resolve_live_decision;
use super::outcome::GatewayOutcome;
use super::plan_cache::PlanCache;
use super::retry::{RetryPacing, retry_not_leader};
use super::route::TaskRoute;
use super::router::route_plan;
use super::version_set::GatewayVersionSet;
use crate::control::server::shared::session::StatementDeadline;

/// Context passed to [`Gateway::execute`].
pub struct QueryContext {
    pub tenant_id: TenantId,
    pub trace_id: TraceId,
    /// Database scope for the query. Used to route collections to vShards
    /// (the database id is folded into the routing hash) and to scope
    /// catalog lookups. Single-database deployments pass
    /// [`DatabaseId::DEFAULT`].
    pub database_id: DatabaseId,
    /// Session-transaction id for resolving the per-transaction staging
    /// overlay (read-your-own-writes) on local SPSC dispatch and for
    /// forwarding on remote `ExecuteRequest`. `None` for autocommit and
    /// non-interactive callers.
    pub txn_id: Option<TxnId>,
    /// Every read this query dispatches must observe all writes committed
    /// before it began. The node that serves each read leg confirms the leg's
    /// group first (see `control::cluster::linearizable_read`). Writes ignore
    /// it: Raft orders them.
    pub linearizable: bool,
}

/// The authorized plan, the roles of the identity that wrote it, and its
/// write lease. The caller holds the lease until the plan's outcome returns.
pub(super) fn authorized_plan_for_context(
    ctx: &QueryContext,
    checked: CloneCheckedTask,
) -> Result<
    (
        PhysicalPlan,
        Vec<String>,
        crate::control::lease::QueryLeaseScope,
    ),
    Error,
> {
    let (authorized, lease) = checked.into_parts();
    let user_roles = authorized.identity().role_names();
    let task = authorized.into_physical_task();
    if task.tenant_id != ctx.tenant_id
        || task.database_id != ctx.database_id
        || task.txn_id != ctx.txn_id
    {
        return Err(Error::Internal {
            detail: "authorized task scope does not match gateway query context".into(),
        });
    }
    Ok((task.plan, user_roles, lease))
}

/// The gateway: routes, dispatches, retries, and caches physical plans.
pub struct Gateway {
    /// `Weak` back-reference to the owning [`SharedState`].
    ///
    /// `SharedState` owns this `Gateway` via its strong `Option<Arc<Gateway>>`
    /// field, so a strong `Arc<SharedState>` here forms a reference cycle
    /// that keeps `SharedState` alive forever (its clone count never reaches
    /// zero on shutdown). Holding it `Weak` breaks the cycle: while the node
    /// runs some other owner always keeps `SharedState` alive, so
    /// [`Gateway::shared`] always upgrades; `None` only occurs during full
    /// teardown, where a clean typed error (never a panic) is correct.
    shared: Weak<SharedState>,
    pub plan_cache: Arc<PlanCache>,
    /// Number of times `retry_not_leader` retried due to a `NotLeader` response.
    /// Each retry attempt after the initial attempt increments this counter.
    /// Observable via [`Gateway::not_leader_retry_count`]. `pub(super)` so the
    /// streaming entry point in `stream.rs` can increment it identically.
    pub(super) not_leader_retry_count: Arc<AtomicU64>,
}

impl Gateway {
    /// Construct a new gateway.
    ///
    /// Must be called after cluster topology / routing table is populated in
    /// `SharedState` (after `cluster::start_raft`) and before listeners bind.
    pub fn new(shared: Arc<SharedState>) -> Self {
        Self {
            plan_cache: Arc::new(PlanCache::default_capacity()),
            shared: Arc::downgrade(&shared),
            not_leader_retry_count: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Upgrade the `Weak` back-reference to a strong `Arc<SharedState>`.
    ///
    /// Always succeeds while the node is running (some other owner keeps
    /// `SharedState` alive). Returns a typed error — never panics — if called
    /// while racing full node teardown, after the last strong `Arc` is gone.
    pub(crate) fn shared(&self) -> Result<Arc<SharedState>, Error> {
        self.shared.upgrade().ok_or_else(|| Error::Internal {
            detail: "gateway: SharedState dropped (node shutting down)".into(),
        })
    }

    /// Total number of NotLeader-triggered retries since this gateway was created.
    ///
    /// Each individual retry attempt (not each NotLeader error) increments the
    /// counter. Useful in tests to assert that the retry path was exercised.
    pub fn not_leader_retry_count(&self) -> u64 {
        self.not_leader_retry_count.load(Ordering::Relaxed)
    }

    /// Execute a pre-planned `PhysicalPlan` against the cluster.
    ///
    /// Returns one `Vec<u8>` payload per vShard result. For point operations
    /// the returned Vec has exactly one element.
    ///
    /// Thin wrapper over [`Gateway::execute_outcome`] that keeps only the
    /// payloads — for the callers that need nothing else.
    pub async fn execute(
        &self,
        ctx: &QueryContext,
        checked: CloneCheckedTask,
    ) -> Result<Vec<Vec<u8>>, Error> {
        self.execute_outcome(ctx, checked)
            .await
            .map(|outcome| outcome.payloads)
    }

    /// Execute a trusted Control-Plane plan that has no external caller.
    ///
    /// User-facing transports must use [`Gateway::execute`] with a capability
    /// minted by the shared authorization service. This entry point exists for
    /// derived fan-out, replay, maintenance, and consensus work whose authority
    /// comes from an already-admitted internal operation.
    pub(crate) async fn execute_internal(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
    ) -> Result<Vec<Vec<u8>>, Error> {
        self.execute_internal_outcome(ctx, plan)
            .await
            .map(|outcome| outcome.payloads)
    }

    /// [`Gateway::execute_outcome`] for a trusted Control-Plane plan.
    pub(crate) async fn execute_internal_outcome(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
    ) -> Result<GatewayOutcome, Error> {
        // A trusted internal write carries no caller roles.
        self.execute_plan_outcome(ctx, plan, &[]).await
    }

    /// Execute a pre-planned `PhysicalPlan`, returning the raw payloads, the
    /// per-shard read watermarks, the vShards every dispatched route read,
    /// and a single route's `NotFound` verdict.
    ///
    /// Each `(vshard, watermark_lsn)` entry is one participating shard's WAL
    /// position (local SPSC response watermark or the remote's
    /// `ExecuteResponse.watermark_lsn`). The transaction read-set homes an
    /// entry on each read vShard.
    pub async fn execute_outcome(
        &self,
        ctx: &QueryContext,
        checked: CloneCheckedTask,
    ) -> Result<GatewayOutcome, Error> {
        match self.admit_traced(ctx, checked).await? {
            super::admit::Admitted::Resolved(outcome) => Ok(outcome),
            super::admit::Admitted::Route {
                plan,
                user_roles,
                lease: _lease,
            } => self.execute_plan_outcome(ctx, *plan, &user_roles).await,
        }
    }

    /// [`super::admit::admit`] with the `gateway.execute` span and OTLP span of
    /// a routed plan around a write that resolves here.
    ///
    /// A routed plan gets both from [`Gateway::execute_plan_outcome`]. A
    /// resolved write never reaches it, so the span covers the resolve and the
    /// commit. A failed admit closes the span with an error status.
    pub(super) async fn admit_traced(
        &self,
        ctx: &QueryContext,
        checked: CloneCheckedTask,
    ) -> Result<super::admit::Admitted, Error> {
        let shared = self.shared()?;
        let span = info_span!(
            "gateway.execute",
            trace_id = %ctx.trace_id,
            tenant_id = ctx.tenant_id.as_u64()
        );
        let start = SystemTime::now();
        let admitted = super::admit::admit(&shared, ctx, checked)
            .instrument(span)
            .await;
        if matches!(admitted, Ok(super::admit::Admitted::Resolved(_)) | Err(_)) {
            shared.trace_exporter.emit(EmitSpanParams {
                span_name: "gateway.execute",
                trace_id: ctx.trace_id,
                start,
                end: SystemTime::now(),
                tenant_id: ctx.tenant_id.as_u64(),
                vshard_id: 0,
                status_ok: admitted.is_ok(),
            });
        }
        admitted
    }

    /// Execute an authorized plan and keep every route's result detail. A
    /// write carries `user_roles` to every replica.
    pub(super) async fn execute_plan_outcome(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
        user_roles: &[String],
    ) -> Result<GatewayOutcome, Error> {
        let shared = self.shared()?;
        let span = info_span!(
            "gateway.execute",
            trace_id = %ctx.trace_id,
            tenant_id = ctx.tenant_id.as_u64()
        );
        let start = SystemTime::now();
        let version_set = self
            .collect_version_set(&plan, ctx.tenant_id.as_u64(), ctx.database_id)
            .await?;
        let result = self
            .execute_with_version_set(ctx, plan, version_set, user_roles)
            .instrument(span)
            .await;
        // Emit an OTLP span covering the whole gateway execute so an
        // enabled collector correlates this with the executor spans
        // emitted by every leaseholder we dispatched to — they all
        // share the same `trace_id`.
        shared.trace_exporter.emit(EmitSpanParams {
            span_name: "gateway.execute",
            trace_id: ctx.trace_id,
            start,
            end: SystemTime::now(),
            tenant_id: ctx.tenant_id.as_u64(),
            vshard_id: 0,
            status_ok: result.is_ok(),
        });

        result
    }

    /// Core execution path: route → dispatch with retry → fuse.
    ///
    /// Returns the fused/collected payloads alongside every route's per-shard
    /// read watermarks (one `(vshard, watermark_lsn)` per participating shard,
    /// accumulated across routes — never collapsed). A write carries
    /// `user_roles` to every replica.
    pub(super) async fn execute_with_version_set(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
        version_set: GatewayVersionSet,
        user_roles: &[String],
    ) -> Result<GatewayOutcome, Error> {
        let shared = self.shared()?;
        let routes = self.compute_routes(plan, ctx)?;
        // A fan-out reads a `NotFound` route as a shard with no slice. A
        // single-route plan keeps it as the Data Plane's verdict.
        let single_route = routes.len() == 1;
        let mut not_found = false;
        let mut point_not_found = false;

        // One deadline for every route and attempt of the statement.
        let deadline = StatementDeadline::of_statement(&shared).tokio_instant();
        let pacing = RetryPacing::from_tuning(&shared.tuning.cluster_transport);
        // Gateway-level byte ceiling: per-route `dispatch_to_data_plane`
        // already caps each shard's payload; this additionally caps the
        // scatter-gather *sum* so an N-shard fan-out can't accumulate
        // N × cap across routes.
        let max_total_bytes = shared.tuning.network.max_query_result_bytes as usize;
        let mut all_payloads: Vec<Vec<u8>> = Vec::new();
        let mut all_shard_watermarks: Vec<(VShardId, Lsn)> = Vec::new();
        // The vShards every route read.
        let mut read_vshards = crate::types::ReadShards::new();
        let mut accumulated_bytes: usize = 0;

        for route in routes {
            let initial_decision = route.decision.clone();
            let vshard_id_for_retry = crate::types::VShardId::new(route.vshard_id);
            let plan_for_retry = route.plan.clone();
            let vshard_id_u32 = route.vshard_id;

            let routing_ref = shared.cluster_routing.as_deref();

            let retry_counter = Arc::clone(&self.not_leader_retry_count);
            let version_set_for_route = version_set.clone();
            let shared_for_route = Arc::clone(&shared);
            let outcome = retry_not_leader(routing_ref, deadline, pacing, move |attempt| {
                if attempt.index > 0 {
                    retry_counter.fetch_add(1, Ordering::Relaxed);
                }
                let plan = plan_for_retry.clone();
                let shared = Arc::clone(&shared_for_route);
                let tenant_id = ctx.tenant_id;
                let database_id = ctx.database_id;
                let trace_id = ctx.trace_id;
                let txn_id = ctx.txn_id;
                let linearizable = ctx.linearizable;
                let version_set = version_set_for_route.clone();
                async move {
                    let decision = resolve_live_decision(&shared, vshard_id_u32);
                    let route = TaskRoute {
                        plan,
                        decision,
                        vshard_id: vshard_id_u32,
                    };
                    dispatch_route(DispatchRouteParams {
                        route,
                        shared: &shared,
                        tenant_id,
                        database_id,
                        trace_id,
                        deadline_ms: attempt.remaining_ms(),
                        version_set: &version_set,
                        txn_id,
                        linearizable,
                        user_roles,
                    })
                    .await
                }
            })
            .await
            .map_err(|e| {
                debug!(
                    vshard_id = vshard_id_for_retry.as_u32(),
                    decision = ?initial_decision,
                    error = %e,
                    "gateway: dispatch failed"
                );
                e
            })?;

            // Accumulate this route's per-shard watermarks — one entry per
            // participating shard, never collapsed to a scalar, so a multi-route
            // read produces one read-set entry per shard.
            all_shard_watermarks.extend(outcome.shard_watermarks);
            not_found = single_route && outcome.not_found;
            point_not_found = single_route && outcome.point_not_found;
            read_vshards.merge(&outcome.read_vshards);

            for p in outcome.payloads {
                accumulated_bytes = accumulated_bytes.saturating_add(p.len());
                if accumulated_bytes > max_total_bytes {
                    return Err(Error::ExecutionLimitExceeded {
                        detail: format!(
                            "scatter-gather result exceeded max_query_result_bytes \
                             ({accumulated_bytes} > {max_total_bytes} bytes)"
                        ),
                    });
                }
                all_payloads.push(p);
            }
        }

        // For broadcast scans, fuse all shard payloads into one. The per-shard
        // watermarks are NOT fused — each participating shard keeps its own
        // read-set entry.
        let payloads = if all_payloads.len() > 1 {
            vec![fuse_payloads(all_payloads)?.payload]
        } else {
            all_payloads
        };
        Ok(GatewayOutcome {
            payloads,
            shard_watermarks: all_shard_watermarks,
            read_vshards,
            not_found,
            point_not_found,
        })
    }

    /// Compute routing decisions for a plan.
    ///
    /// Acquires the routing guard and catalog reference, builds the
    /// `strategy_fn` closure from the catalog, and calls [`route_plan`].
    /// The routing guard is dropped before this function returns so the
    /// caller's future remains `Send`.
    ///
    /// Shared by [`execute_with_version_set`] and [`Gateway::execute_stream`].
    pub(super) fn compute_routes(
        &self,
        plan: PhysicalPlan,
        ctx: &QueryContext,
    ) -> Result<Vec<TaskRoute>, Error> {
        // A `ClusterArray` plan runs through this node's array coordinator: it
        // has no wire encoding and no Data-Plane handler. Array DDL proposes a
        // replicated catalog entry: a route opens the array on one node only.
        let local_only = if matches!(plan, PhysicalPlan::ClusterArray(_)) {
            Some("a ClusterArray plan runs through the array coordinator")
        } else if crate::control::array_catalog::ddl::is_array_ddl(&plan) {
            Some("array DDL runs through the replicated array catalog")
        } else {
            None
        };
        if let Some(reason) = local_only {
            return Err(Error::Internal {
                detail: format!("gateway: {reason}, never a gateway route"),
            });
        }
        // Fail-closed safety floor: refuse a cross-collection write whose source
        // and target are not co-resident on one Data-Plane core. This runs in
        // BOTH single-node and cluster mode — the single-node early-return in
        // `route_plan` bypasses `route_single_collection`, which is exactly the
        // multi-core scenario that returns silently wrong results.
        let shared = self.shared()?;
        super::colocation_guard::guard_cross_collection_write(&shared, ctx.database_id, &plan)?;

        let routing_guard = shared
            .cluster_routing
            .as_ref()
            .map(|rw| rw.read().unwrap_or_else(|p| p.into_inner()));
        let routing = routing_guard.as_deref();
        let catalog = Some(shared.credentials.catalog());
        let database_id = ctx.database_id;
        let tenant_id = ctx.tenant_id.as_u64();
        let strategy_fn = |name: &str| {
            catalog
                .and_then(|c| c.get_collection(database_id, tenant_id, name).ok())
                .flatten()
                .map(|col| col.partition_strategy)
                .unwrap_or_default()
        };
        route_plan(
            plan,
            shared.node_id,
            routing,
            ctx.database_id,
            strategy_fn,
            &UnwiredKeyExtractor,
        )
        // routing_guard dropped here
    }
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
