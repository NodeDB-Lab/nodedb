// SPDX-License-Identifier: BUSL-1.1

//! Streaming gateway entry point for trusted internal gather plans.
//!
//! Unlike [`Gateway::execute_stream_internal`], this helper preserves
//! session transaction context (`txn_id`), read-cut waits, and `NotFound`
//! shard metadata (`read_vshards` + `watermark_lsn`) across local and remote
//! routes while streaming local SPSC scan chunks incrementally.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::StreamExt;
use nodedb_physical::physical_plan::PhysicalPlan;

use crate::Error;
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::control::local_dispatch::{is_not_found, reject_data_plane_error};
use crate::control::server::result_stream::{ResultStream, RowBatch, stream_response_channel};
use crate::control::server::shared::session::{StatementDeadline, connection_stream};
use crate::control::server::shared::write_admission::plan_is_write;
use crate::control::state::SharedState;
use crate::types::{ReadConsistency, VShardId};

use super::core::{Gateway, QueryContext};
use super::dispatch_remote::{RemoteDispatchArgs, dispatch_remote};
use super::dispatch_remote_stream::dispatch_remote_stream;
use super::live_leaders::resolve_live_decision;
use super::read_leg::{confirm_local_read, linearizable_read_groups};
use super::retry::{RetryPacing, retry_not_leader};
use super::route::{RouteDecision, TaskRoute};
use super::version_check::check_local_descriptor_versions;

struct LocalStreamLeg<'a> {
    route: TaskRoute,
    shared: &'a Arc<SharedState>,
    ctx: &'a QueryContext,
    deadline_ms: u64,
    version_set: &'a super::version_set::GatewayVersionSet,
    read_groups: &'a [u64],
    max_result_bytes: usize,
}

impl Gateway {
    /// Stream a read plan across its owning vShards, enforcing `max_result_bytes`
    /// cumulatively across each route (`usize::MAX` when streaming into disk spill).
    pub(crate) async fn stream_internal_outcome(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
        max_result_bytes: usize,
    ) -> Result<ResultStream, Error> {
        let shared = self.shared()?;
        let version_set = self
            .collect_version_set(&plan, ctx.tenant_id.as_u64(), ctx.database_id)
            .await?;
        let routes = self.compute_routes(plan, ctx)?;
        let deadline = StatementDeadline::of_statement(&shared).tokio_instant();
        let pacing = RetryPacing::from_tuning(&shared.tuning.cluster_transport);

        let mut per_route: Vec<ResultStream> = Vec::with_capacity(routes.len());
        for route in routes {
            let vshard_id_u32 = route.vshard_id;
            let plan_for_retry = route.plan.clone();
            let routing_ref = shared.cluster_routing.as_deref();
            let retry_counter = Arc::clone(&self.not_leader_retry_count);
            let version_set_for_route = version_set.clone();
            let shared_for_route = Arc::clone(&shared);

            let stream = retry_not_leader(routing_ref, deadline, pacing, move |attempt| {
                if attempt.index > 0 {
                    retry_counter.fetch_add(1, Ordering::Relaxed);
                }
                let plan = plan_for_retry.clone();
                let shared = Arc::clone(&shared_for_route);
                let version_set = version_set_for_route.clone();
                async move {
                    let decision = resolve_live_decision(&shared, vshard_id_u32);
                    let route = TaskRoute {
                        plan,
                        decision,
                        vshard_id: vshard_id_u32,
                    };
                    dispatch_gather_stream_route(
                        &shared,
                        ctx,
                        route,
                        attempt.remaining_ms(),
                        &version_set,
                        max_result_bytes,
                    )
                    .await
                }
            })
            .await?;
            per_route.push(stream);
        }

        Ok(Box::pin(futures::stream::select_all(per_route)))
    }
}

async fn dispatch_gather_stream_route(
    shared: &Arc<SharedState>,
    ctx: &QueryContext,
    route: TaskRoute,
    deadline_ms: u64,
    version_set: &super::version_set::GatewayVersionSet,
    max_result_bytes: usize,
) -> Result<ResultStream, Error> {
    if plan_is_write(&route.plan) {
        return Err(Error::Internal {
            detail: "stream_internal_outcome cannot execute writes".into(),
        });
    }
    let read_groups = linearizable_read_groups(shared, &route, ctx.linearizable)?;
    match route.decision {
        RouteDecision::Local => {
            dispatch_local_stream_route(LocalStreamLeg {
                route,
                shared,
                ctx,
                deadline_ms,
                version_set,
                read_groups: &read_groups,
                max_result_bytes,
            })
            .await
        }
        RouteDecision::Remote { node_id, vshard_id } => {
            let remote_args = RemoteDispatchArgs {
                plan: route.plan,
                shared,
                node_id,
                vshard_id,
                tenant_id: ctx.tenant_id,
                database_id: ctx.database_id,
                trace_id: ctx.trace_id,
                deadline_ms,
                version_set,
                txn_id: ctx.txn_id,
                linearizable: ctx.linearizable,
                read_groups,
                user_roles: Vec::new(),
            };
            if ctx.txn_id.is_some() {
                // In-transaction remote reads require `ExecuteResponse.read_vshards`
                // for OCC commit validation; `ExecuteStreamChunk` omits it.
                let outcome = dispatch_remote(remote_args).await?;
                let watermark_lsn = outcome
                    .shard_watermarks
                    .iter()
                    .map(|(_, lsn)| *lsn)
                    .max()
                    .unwrap_or(crate::types::Lsn::ZERO);
                let read_vshards = outcome.read_vshards;
                if outcome.payloads.is_empty() {
                    let batch = RowBatch {
                        payload: Vec::new(),
                        watermark_lsn,
                        read_vshards,
                    };
                    return Ok(Box::pin(futures::stream::once(async move { Ok(batch) })));
                }
                let batches = outcome.payloads.into_iter().map(move |payload| {
                    Ok(RowBatch {
                        payload,
                        watermark_lsn,
                        read_vshards: read_vshards.clone(),
                    })
                });
                Ok(Box::pin(futures::stream::iter(batches)))
            } else {
                dispatch_remote_stream(remote_args).await
            }
        }
        RouteDecision::Broadcast { .. } => Err(Error::Internal {
            detail: "dispatcher: Broadcast route reached gather stream — should have been split"
                .into(),
        }),
        RouteDecision::LeaderUnknown { vshard_id } => Err(Error::NotLeader {
            vshard_id: VShardId::new(vshard_id as u32),
            leader_node: 0,
            leader_addr: String::new(),
            leader_term: 0,
        }),
    }
}

async fn dispatch_local_stream_route(leg: LocalStreamLeg<'_>) -> Result<ResultStream, Error> {
    let LocalStreamLeg {
        route,
        shared,
        ctx,
        deadline_ms,
        version_set,
        read_groups,
        max_result_bytes,
    } = leg;
    check_local_descriptor_versions(shared, ctx.tenant_id, ctx.database_id, version_set)?;
    confirm_local_read(
        shared,
        ctx.database_id,
        &route.plan,
        read_groups,
        deadline_ms,
    )
    .await?;
    let cut_groups = crate::control::read_cut::cut_read_groups(
        shared,
        ctx.database_id,
        &route.plan,
        Some(route.vshard_id),
    )?;
    let dl = StatementDeadline::after(Duration::from_millis(deadline_ms));
    crate::control::read_cut::await_read_cut(shared, &route.plan, &cut_groups, dl).await?;

    let request_id = shared.next_request_id();
    let vshard_id = VShardId::new(route.vshard_id);
    let request = Request {
        request_id,
        tenant_id: ctx.tenant_id,
        database_id: ctx.database_id,
        vshard_id,
        stream: connection_stream::current(),
        plan: route.plan,
        deadline: dl.instant(),
        priority: Priority::Normal,
        trace_id: ctx.trace_id,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: ctx.txn_id,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    };

    let mut rx = shared.tracker.register(request_id);
    let dispatched = shared
        .dispatcher
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .dispatch(request);
    if let Err(error) = dispatched {
        shared.tracker.cancel(&request_id);
        return Err(error);
    }

    let first = match tokio::time::timeout_at(dl.tokio_instant(), rx.recv()).await {
        Err(_) => {
            shared.tracker.cancel(&request_id);
            return Err(Error::DeadlineExceeded { request_id });
        }
        Ok(None) => {
            return Err(Error::Dispatch {
                detail: format!("local gather stream {request_id} closed without response"),
            });
        }
        Ok(Some(resp)) => resp,
    };

    if first.status == Status::Error {
        if is_not_found(&first) {
            let batch = RowBatch {
                payload: Vec::new(),
                watermark_lsn: first.watermark_lsn,
                read_vshards: first.read_vshards,
            };
            return Ok(Box::pin(futures::stream::once(async move { Ok(batch) })));
        }
        reject_data_plane_error(&first)?;
    }

    let first_len = first.payload.len();
    if first_len > max_result_bytes {
        return Err(Error::ExecutionLimitExceeded {
            detail: format!(
                "query result exceeded max_query_result_bytes ({first_len} > {max_result_bytes} bytes)"
            ),
        });
    }

    let is_partial = first.partial;
    let first_batch = RowBatch {
        payload: first.payload.to_vec(),
        watermark_lsn: first.watermark_lsn,
        read_vshards: first.read_vshards,
    };
    let head = futures::stream::once(async move { Ok(first_batch) });
    if !is_partial {
        return Ok(Box::pin(head));
    }
    let remaining_budget = max_result_bytes.saturating_sub(first_len);
    let tail = stream_response_channel(rx, remaining_budget, true);
    Ok(Box::pin(head.chain(tail)))
}
