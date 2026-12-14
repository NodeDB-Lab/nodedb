// SPDX-License-Identifier: BUSL-1.1

//! Root-level `Gather` and `Broadcast` exchange resolution: fan a child plan
//! to every vShard and merge, with a streaming fast path for `Gather`.

use std::sync::Arc;

use nodedb_physical::physical_plan::PhysicalPlan;

use crate::control::server::exchange::gather::{gather_all_vshards, outcome_to_response};
use crate::control::server::exchange::gather_outcome::GatherOutcome;
use crate::control::server::exchange::gather_spill::PlanSpillGuard;
use crate::control::server::exchange::resolve::capture::{
    DistributedReadCapture, push_collection_capture, unmaterialized_probe_collection,
};
use crate::control::state::SharedState;

use crate::control::server::exchange::read_scope::ReadScope;

use super::dispatch::resolve_exchange;
use super::entry::Resolved;

enum GatherChild {
    NeedsGather(Box<PhysicalPlan>),
    Ready(Resolved),
}

async fn resolve_child_for_gather(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<GatherChild> {
    let child = match Box::pin(resolve_exchange(state, ctx, child, captures)).await? {
        Resolved::Plan(p, _) => *p,
        other @ (Resolved::Gathered(..) | Resolved::Stream(..)) => {
            return Ok(GatherChild::Ready(other));
        }
    };
    // Inside a transaction a per-shard aggregate reads its own staged
    // writes through the collection's engine scan.
    match super::txn_source_arm::txn_aggregate(state, ctx, captures, child).await? {
        super::txn_source_arm::TxnRewrite::Resolved(resolved) => Ok(GatherChild::Ready(resolved)),
        super::txn_source_arm::TxnRewrite::Unchanged(plan) => Ok(GatherChild::NeedsGather(plan)),
    }
}

async fn gather_and_capture(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    as_aggregate: bool,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    let probe_collection = ctx
        .txn_id
        .is_some()
        .then(|| unmaterialized_probe_collection(&child))
        .flatten();
    let _spill_guard = PlanSpillGuard::from_plan(Arc::clone(&state.spill_quota), &child);
    let outcome: GatherOutcome = gather_all_vshards(state, child, ctx).await?;
    push_collection_capture(
        state,
        ctx,
        probe_collection.as_deref(),
        &outcome.read_vshards,
        captures,
    )?;
    let payload = outcome.merged_rows(as_aggregate)?;
    Ok(Resolved::Gathered(
        outcome_to_response(payload, outcome.watermark_lsn, outcome.read_vshards),
        outcome.shard_watermarks,
        std::mem::take(captures),
    ))
}

/// Resolve a root-level `Exchange{Gather}` node.
pub(super) async fn resolve_gather(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    as_aggregate: bool,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    let child = match resolve_child_for_gather(state, ctx, child, captures).await? {
        GatherChild::NeedsGather(plan) => *plan,
        GatherChild::Ready(resolved) => return Ok(resolved),
    };

    // Streaming fast path: a non-aggregate, unordered scan can stream
    // straight to the client without coordinator-side materialization.
    //
    // `gateway.execute_stream_internal` routes the scan to its owning
    // vShard — local cores when this node owns it, or the remote owner over
    // QUIC (L4 streaming transport) — and merges the per-route streams with
    // `select_all`.
    //
    // Aggregate gathers keep the materialize-then-merge behaviour.
    //
    // An in-transaction read (`txn_id.is_some()`) also keeps the
    // materialize path: streaming collapses per-core watermarks into one
    // value, but a transaction must record each participating shard for
    // snapshot validation, so it takes the `gather_all_vshards` branch below
    // whose `GatherOutcome` preserves `shard_watermarks`.
    if !as_aggregate && ctx.txn_id.is_none() && child.is_streamable_unordered_scan() {
        let gateway = state.installed_gateway()?;
        let query_ctx = crate::control::gateway::core::QueryContext {
            tenant_id: ctx.tenant_id,
            trace_id: ctx.trace_id,
            database_id: ctx.database_id,
            txn_id: None,
            linearizable: ctx.linearizable,
        };
        let stream = gateway.execute_stream_internal(&query_ctx, child).await?;
        return Ok(Resolved::Stream(stream));
    }

    gather_and_capture(state, ctx, child, as_aggregate, captures).await
}

/// Resolve a root-level `Exchange{Broadcast}` node: unusual but treated as
/// Gather without merge.
pub(super) async fn resolve_broadcast(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    let child = match resolve_child_for_gather(state, ctx, child, captures).await? {
        GatherChild::NeedsGather(plan) => *plan,
        GatherChild::Ready(resolved) => return Ok(resolved),
    };
    gather_and_capture(state, ctx, child, false, captures).await
}
