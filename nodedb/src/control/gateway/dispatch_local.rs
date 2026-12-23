// SPDX-License-Identifier: BUSL-1.1

//! Local route dispatch: a plan this node applies on its own cores, over
//! the SPSC bridge or through a Raft proposal.

use std::sync::Arc;

use crate::Error;
use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::local_dispatch::reject_data_plane_error;
use crate::control::server::dispatch_utils::{
    AutocommitWrite, RoutedRead, dispatch_autocommit_write, dispatch_routed_read_to_data_plane,
};
use crate::control::server::exchange::ReadRequester;
use crate::control::server::shared::write_admission::plan_is_write;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, Lsn, TenantId, TraceId, TxnId, VShardId};

use super::dispatcher::DispatchOutcome;
use super::route::TaskRoute;
use super::router::is_task_vshard_scoped;
use super::version_check::check_local_descriptor_versions;
use super::version_set::GatewayVersionSet;

/// Session and trace context of one local dispatch.
pub(super) struct LocalContext<'a> {
    pub(super) shared: &'a Arc<SharedState>,
    pub(super) tenant_id: TenantId,
    pub(super) database_id: DatabaseId,
    pub(super) trace_id: TraceId,
    pub(super) txn_id: Option<TxnId>,
    pub(super) version_set: &'a GatewayVersionSet,
    /// Roles of the identity that wrote the statement, carried on the write.
    pub(super) user_roles: &'a [String],
}

/// Local dispatch via SPSC bridge.
///
/// Carries `txn_id` so the Data Plane can resolve this session transaction's
/// staging overlay (read-your-own-writes) for in-block SQL and direct ops.
pub(super) async fn dispatch_local(
    mut route: TaskRoute,
    ctx: LocalContext<'_>,
) -> Result<DispatchOutcome, Error> {
    let LocalContext {
        shared,
        tenant_id,
        database_id,
        trace_id,
        txn_id,
        version_set,
        user_roles,
    } = ctx;
    // Staying on this node does not make the plan fresh: a DDL can bump a
    // descriptor between planning and dispatch, and a drain that times out is
    // force-ended. Fence the local plan against this node's catalog exactly as
    // the leaseholder fences a forwarded one.
    check_local_descriptor_versions(shared, tenant_id, database_id, version_set)?;

    let vshard_id = VShardId::new(route.vshard_id);

    if txn_id.is_some()
        && matches!(
            &route.plan,
            PhysicalPlan::Crdt(
                nodedb_physical::physical_plan::CrdtOp::Apply { .. }
                    | nodedb_physical::physical_plan::CrdtOp::ApplyAuthenticated { .. }
            )
        )
    {
        return Err(Error::CrdtApplyForbiddenInTransaction);
    }

    // A KV write's declared columns resolve here, in place, before it is
    // proposed or staged.
    crate::control::planner::kv_declared_columns::resolve_kv_declared_columns(
        shared,
        tenant_id,
        &mut route.plan,
    )?;

    // A proposal carries resolved rows: the proposer resolves a timeseries
    // ingest before its entry exists.
    let resolved = if txn_id.is_none() {
        crate::control::write_resolve::resolve_for_log(
            shared,
            crate::control::write_resolve::WriteResolveContext {
                tenant_id,
                database_id,
                trace_id: crate::types::TraceId::ZERO,
            },
            vshard_id,
            &route.plan,
        )
        .await?
    } else {
        // A staged write lands in the transaction's redo at COMMIT, so its
        // volatile DEFAULTs bind now, as an autocommit write's do above.
        crate::control::write_resolve::bind_volatile_defaults(
            shared,
            tenant_id,
            database_id,
            &route.plan,
        )?
    };
    let plan = resolved.unwrap_or(route.plan);

    if txn_id.is_none()
        && let Some(entry) = crate::control::wal_replication::to_replicated_entry(
            tenant_id,
            database_id,
            vshard_id,
            &crate::control::wal_replication::ReplicableWrite::decide_for_replication(&plan)?,
        )?
    {
        let entry = entry.with_user_roles(user_roles.to_vec());
        let proposer = shared.async_raft_proposer()?;
        let payload = crate::control::wal_replication::propose_replicated_entry(
            shared,
            proposer,
            entry,
            crate::control::server::shared::session::StatementDeadline::of_statement(shared)
                .tokio_instant(),
        )
        .await?
        .payload;
        return Ok(DispatchOutcome {
            payloads: vec![payload],
            // A write carries no read watermark (Lsn::ZERO) and scans no
            // vShard a read-set entry names.
            shard_watermarks: vec![(vshard_id, Lsn::ZERO)],
            read_vshards: crate::types::ReadShards::new(),
            not_found: false,
            point_not_found: false,
        });
    }

    let resp = dispatch_local_plan(LocalPlan {
        shared,
        tenant_id,
        database_id,
        vshard_id,
        plan,
        trace_id,
        txn_id,
        user_roles,
    })
    .await?;
    // The remote sibling turns `ExecuteResponse.error` into `Err`; the local
    // route must reject its own error status the same way. Keeping only the
    // payload hands a post-scan operator's failed expression back as an
    // empty success — an error status is not an empty result set.
    reject_data_plane_error(&resp)?;
    Ok(DispatchOutcome {
        payloads: vec![resp.payload.to_vec()],
        shard_watermarks: vec![(vshard_id, resp.watermark_lsn)],
        read_vshards: resp.read_vshards.clone(),
        not_found: crate::control::local_dispatch::is_not_found(&resp),
        point_not_found: resp.status == crate::bridge::envelope::Status::NotFound,
    })
}

/// One plan this node applies on its own cores.
struct LocalPlan<'a> {
    shared: &'a Arc<SharedState>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: PhysicalPlan,
    trace_id: TraceId,
    txn_id: Option<TxnId>,
    user_roles: &'a [String],
}

/// Dispatch a plan to this node's cores on the route its class needs.
///
/// A base-state write enters the funnel with `AppendHere`, which appends its
/// redo record under the write-admission guard. It reaches here when no Raft
/// proposal carries it: a plan with no replicated encoding, or a write a
/// transaction cannot buffer. The transaction meta-ops
/// own their durability, and a staged write is logged at COMMIT, so both take
/// the read route with everything else.
///
/// An autocommit CRDT op that moves the Loro frontier runs inside the vShard's
/// admission sequencer. A replicated CRDT write is serialized by the
/// sequenced proposer, so this covers the frontier ops with no replicated
/// form. Without it, such an op can interleave with an admission preview
/// and its fenced apply.
async fn dispatch_local_plan(local: LocalPlan<'_>) -> Result<Response, Error> {
    let LocalPlan {
        shared,
        tenant_id,
        database_id,
        vshard_id,
        plan,
        trace_id,
        txn_id,
        user_roles,
    } = local;
    if plan_is_write(&plan) && !is_task_vshard_scoped(&plan) {
        let frontier_mutation = txn_id.is_none()
            && matches!(
                &plan,
                PhysicalPlan::Crdt(op) if crate::control::crdt_admission::changes_crdt_frontier(op)
            );
        let write = AutocommitWrite {
            tenant_id,
            database_id,
            vshard_id,
            // The connection the statement runs on, or internal work.
            stream: crate::control::server::shared::session::connection_stream::current(),
            plan,
            trace_id,
            event_source: crate::event::EventSource::User,
            txn_id,
            user_roles: user_roles.to_vec(),
        };
        if frontier_mutation {
            return shared
                .vshard_admission_sequencer
                .run(vshard_id, || dispatch_autocommit_write(shared, write))
                .await;
        }
        return dispatch_autocommit_write(shared, write).await;
    }
    dispatch_routed_read_to_data_plane(
        shared,
        RoutedRead {
            tenant_id,
            database_id,
            vshard_id,
            plan,
            trace_id,
            txn_id,
            // The route carries the statement's roles: a set operation in the
            // plan evaluates its computed columns for that requester.
            requester: Some(ReadRequester::for_roles(user_roles.to_vec())),
        },
    )
    .await
}
