// SPDX-License-Identifier: BUSL-1.1

//! Propose a resolved write through Raft, exactly as an ordinary replicated
//! write is proposed.

use std::sync::atomic::Ordering;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::control::gateway::core::QueryContext;
use crate::control::planner::calvin::is_sequenced_graph_write;
use crate::control::server::dispatch_utils::{ReadPlacement, read_placement};
use crate::control::state::SharedState;
use crate::control::wal_replication::{
    ReplicableWrite, propose_replicated_entry, to_replicated_entry,
};
use crate::types::{RequestId, TraceId, VShardId};

use super::resolver::WriteResolveContext;

/// One propose attempt's outcome.
pub(super) enum ProposeOutcome {
    /// Committed and applied; carries the response the statement returns.
    Applied(Response),
    /// The shipped row set no longer matches current state (concurrent
    /// drift). Nothing was applied — re-resolve and retry.
    RetryRequired,
}

/// Propose `plan` — a resolved write — through the live Raft proposer and
/// await commit + apply. The entry carries `user_roles`. On a node that
/// holds no replica of the group, the gateway routes `plan` to the group's
/// leader, which proposes it. An edge write runs as a Calvin transaction, which
/// each node submits itself.
pub(super) async fn propose_resolved(
    state: &SharedState,
    ctx: WriteResolveContext,
    collection: &str,
    vshard_id: VShardId,
    plan: PhysicalPlan,
    user_roles: &[String],
) -> crate::Result<ProposeOutcome> {
    // A node that holds no replica of the group cannot propose to it.
    if !is_sequenced_graph_write(&plan)
        && matches!(
            read_placement(state, vshard_id, None)?,
            ReadPlacement::Owner
        )
    {
        return propose_on_owner(state, ctx, plan, user_roles).await;
    }
    let proposer = state.async_raft_proposer()?;
    // The resolved op stamps `DecidedEarlierInRequest`, so this never refuses.
    let replicable = ReplicableWrite::decide_for_replication(&plan)?;
    let entry = to_replicated_entry(ctx.tenant_id, ctx.database_id, vshard_id, &replicable)?
        .ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "write-resolve: resolved plan for '{collection}' did not map to a replicated write"
            ),
        })?
        .with_user_roles(user_roles.to_vec());

    let deadline = crate::control::server::shared::session::StatementDeadline::of_statement(state)
        .tokio_instant();
    outcome_of(
        state,
        propose_replicated_entry(state, proposer, entry, deadline)
            .await
            .map(|applied| applied.payload),
    )
}

/// Route the resolved `plan` to the leader of its group, which proposes it.
/// The leader reports drift with the same `OllpRetryRequired` verdict.
async fn propose_on_owner(
    state: &SharedState,
    ctx: WriteResolveContext,
    plan: PhysicalPlan,
    user_roles: &[String],
) -> crate::Result<ProposeOutcome> {
    let gateway = state.installed_gateway()?;
    let query = QueryContext {
        tenant_id: ctx.tenant_id,
        trace_id: owner_hop_trace(ctx.trace_id),
        database_id: ctx.database_id,
        txn_id: None,
        linearizable: false,
    };
    let applied = gateway
        .execute_resolved_write(&query, plan, user_roles)
        .await
        .map(|outcome| outcome.payloads.into_iter().next().unwrap_or_default());
    outcome_of(state, applied)
}

/// The trace the owner hop carries: the statement's own, or a new one for a
/// statement that has none.
fn owner_hop_trace(statement: TraceId) -> TraceId {
    if statement == TraceId::ZERO {
        TraceId::generate()
    } else {
        statement
    }
}

/// The propose outcome of one applied or refused resolved write.
fn outcome_of(
    state: &SharedState,
    applied: crate::Result<Vec<u8>>,
) -> crate::Result<ProposeOutcome> {
    match applied {
        Ok(payload) => {
            let request_id =
                RequestId::new(state.request_id_counter.fetch_add(1, Ordering::Relaxed));
            let response = Response {
                request_id,
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload: payload.into(),
                // A write carries no read watermark.
                watermark_lsn: crate::types::Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                // A write scans no vShard a read-set entry names.
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            };
            Ok(ProposeOutcome::Applied(response))
        }
        Err(e) if is_resolution_drift(&e) => Ok(ProposeOutcome::RetryRequired),
        Err(e) => Err(e),
    }
}

/// Whether `error` says a resolved write no longer matches the state it was
/// resolved against. The write applied nothing, so a new resolve and a new
/// write are safe.
///
/// A write that applies on one group reports the Data Plane's
/// `OllpRetryRequired`. A write that runs as a Calvin transaction, as every
/// edge write does, reports the abort its participants voted.
pub(crate) fn is_resolution_drift(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::DataPlane(ErrorCode::OllpRetryRequired)
            | crate::Error::CalvinSerializationConflict
    )
}

#[cfg(test)]
#[path = "propose_tests.rs"]
mod tests;
