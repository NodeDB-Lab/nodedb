// SPDX-License-Identifier: BUSL-1.1

//! Root-level `Gather` and `Broadcast` exchange resolution: fan a child plan
//! to every vShard and merge, with a streaming fast path for `Gather`.

use std::sync::Arc;

use nodedb_physical::physical_plan::PhysicalPlan;

use crate::control::server::exchange::full_scan::{ScanSide, read_set_scan_plan};
use crate::control::server::exchange::gather::{gather_all_vshards, outcome_to_response};
use crate::control::server::exchange::gather_outcome::GatherOutcome;
use crate::control::server::exchange::gather_spill::PlanSpillGuard;
use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::state::SharedState;

use crate::control::server::exchange::read_scope::ReadScope;

use super::dispatch::resolve_exchange;
use super::entry::Resolved;

/// Resolve a root-level `Exchange{Gather}` node.
pub(super) async fn resolve_gather(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    as_aggregate: bool,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    let ReadScope {
        database_id,
        tenant_id,
        trace_id,
        txn_id,
        linearizable,
        ..
    } = ctx;
    let child = match Box::pin(resolve_exchange(state, ctx, child, captures)).await? {
        Resolved::Plan(p) => *p,
        Resolved::Gathered(resp, wms, caps) => {
            return Ok(Resolved::Gathered(resp, wms, caps));
        }
        // A nested Exchange that itself resolved to a stream cannot be
        // re-wrapped by an outer Gather without materializing first;
        // surface it as the stream (the outer Gather is redundant —
        // nested root-level Gathers do not occur in practice, but if one
        // did, the inner stream is already the correct result).
        Resolved::Stream(s) => return Ok(Resolved::Stream(s)),
    };

    // Inside a transaction a per-shard aggregate reads its own staged
    // writes through the collection's engine scan.
    let child = match super::txn_source_arm::txn_aggregate(state, ctx, captures, child).await? {
        super::txn_source_arm::TxnRewrite::Resolved(resolved) => return Ok(resolved),
        super::txn_source_arm::TxnRewrite::Unchanged(plan) => *plan,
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
    // snapshot validation, so it takes the
    // `gather_all_vshards` branch below whose `GatherOutcome` preserves
    // `shard_watermarks`.
    if !as_aggregate && txn_id.is_none() && child.is_streamable_unordered_scan() {
        let gateway = state.installed_gateway()?;
        let ctx = crate::control::gateway::core::QueryContext {
            tenant_id,
            trace_id,
            database_id,
            txn_id: None,
            linearizable,
        };
        let stream = gateway.execute_stream_internal(&ctx, child).await?;
        return Ok(Resolved::Stream(stream));
    }

    // Determine the single base collection this gather observes for the
    // transaction read-set BEFORE the child plan is moved into the
    // gather. For a gathered `HashJoin` it is the probe (left) collection
    // scanned locally on the routed vShard; the build (right) collection
    // is captured separately at its own gather point in `join_input`. For
    // any other single-collection gather it is the child's own
    // collection. Only in-transaction reads need captures (the read-set
    // is only recorded inside a transaction block), so autocommit skips
    // the catalog lookup entirely.
    let probe_collection: Option<String> = if txn_id.is_some() {
        match &child {
            PhysicalPlan::Query(nodedb_physical::physical_plan::QueryOp::HashJoin {
                left_collection,
                ..
            }) => Some(left_collection.to_string()),
            other => other.collection().map(str::to_owned),
        }
    } else {
        None
    };

    let _spill_guard = PlanSpillGuard::from_plan(Arc::clone(&state.spill_quota), &child);
    let outcome: GatherOutcome = gather_all_vshards(state, child, ctx).await?;

    // Record the probe/single-collection read at its OWN observed read
    // versions (the gathered collection's version per vShard), scoped to
    // a bare single-collection scan so the commit-time OCC validator
    // re-homes and revalidates exactly that collection's vshard. A
    // `HashJoin` plan will otherwise collapse to the left collection
    // alone via `extract_collection` and miss the build side (captured
    // separately in `join_input`).
    // A collection the catalog no longer holds records an absence read.
    if let Some(coll) = probe_collection {
        let scan_plan = read_set_scan_plan(
            state,
            database_id,
            tenant_id,
            ScanSide::read_set_only(&coll),
        )?;
        captures.push(DistributedReadCapture {
            scan_plan,
            read_vshards: outcome.read_vshards.clone(),
        });
    }

    let payload = outcome.merged_rows(as_aggregate)?;
    Ok(Resolved::Gathered(
        outcome_to_response(payload, outcome.watermark_lsn, outcome.read_vshards),
        outcome.shard_watermarks,
        std::mem::take(captures),
    ))
}

/// Resolve a root-level `Exchange{Broadcast}` node: unusual but treated as
/// Gather without merge.
pub(super) async fn resolve_broadcast(
    state: &SharedState,
    ctx: ReadScope<'_>,
    child: PhysicalPlan,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Resolved> {
    let _spill_guard = PlanSpillGuard::from_plan(Arc::clone(&state.spill_quota), &child);
    let outcome = gather_all_vshards(state, child, ctx).await?;
    Ok(Resolved::Gathered(
        outcome_to_response(
            outcome.merged_rows(false)?,
            outcome.watermark_lsn,
            outcome.read_vshards,
        ),
        outcome.shard_watermarks,
        std::mem::take(captures),
    ))
}
