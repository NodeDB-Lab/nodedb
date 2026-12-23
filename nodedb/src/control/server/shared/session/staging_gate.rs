// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral in-transaction write-routing gate.
//!
//! Decides, for a single physical task, whether it is:
//!
//! - a read, handed back for the caller's read dispatch;
//! - a write that applies now on the durable autocommit route: outside a
//!   transaction block, or a write a transaction cannot buffer;
//! - a write buffered for COMMIT-time replay ("OK" now, durable apply later);
//! - a stageable write applied to the per-transaction overlay now (real
//!   command tag and statement-time constraint errors), still buffered for
//!   COMMIT's durable replay.
//!
//! A write never comes back as a read, so no caller can send one down the
//! read route, which appends no WAL record.
//!
//! This is the shared seam every protocol's dispatch loop routes through
//! (pgwire SQL today; native and the DSL/UPSERT path in later units), so the
//! staging decision lives in exactly one place. No pgwire types are
//! referenced here — callers translate the neutral [`InTxnRoute`] outcome
//! into their own protocol's response type.

use std::future::Future;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::control::gateway::RouteDecision;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::check_constraint::resolve_check_facts;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_staged_write};
use crate::control::server::shared::quota_admission::admit_quota_for_dispatch;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::server::shared::sql::staging_predicates::{
    require_affected_count, stageable_write_shape, stages_returning,
};
use crate::control::server::shared::write_admission::{plan_is_write, plan_requires_txn_buffering};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TxnId, VShardId};
use nodedb_physical::physical_plan::{CheckFacts, ClusterArrayOp, CrdtOp, DocumentOp, MetaOp};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::array_fanout_stage::stage_cluster_array_write;
use super::connection::SessionId;
use super::leader_forward::{forward_to_leader, resolve_leader};
use super::state::TransactionState;
use super::store::SessionStore;
pub use super::txn_ctx::{DetachedTxnScope, DmlTxnCtx};
pub use crate::control::server::shared::sql::staging_predicates::StagedTagKind;

/// Outcome of routing a single task through the in-transaction staging gate.
pub enum InTxnRoute {
    /// Not a write. The task is handed back for the caller's read dispatch.
    /// Inside a transaction block it carries the transaction id, so the Data
    /// Plane reads this transaction's overlay (read-your-own-writes).
    Read(Box<PhysicalTask>),
    /// A write that applies now, on the caller's durable autocommit route:
    /// the session is outside a transaction block. Inside a block, a write
    /// the transaction cannot buffer is refused with
    /// [`crate::Error::NotInTransactionBlock`] instead.
    ///
    /// The caller must dispatch it through the write funnel with
    /// `AppendHere`, or propose it through Raft in cluster mode
    /// (`dispatch_utils::dispatch_authorized_durable_write`). The read route
    /// appends no WAL record, and it refuses such a write.
    Autocommit(Box<PhysicalTask>),
    /// A non-stageable write: buffered for COMMIT-time replay. The caller
    /// pushes an immediate "OK" tag.
    Buffered,
    /// A stageable write: applied to the per-transaction overlay now, with
    /// the real outcome available for a "command complete" tag. Also
    /// buffered (unchanged) for COMMIT's durable replay.
    Staged(StagedWriteOutcome),
}

/// The result of staging a write into the per-transaction overlay.
pub struct StagedWriteOutcome {
    pub kind: StagedTagKind,
    pub affected: usize,
    /// The stage handler's raw response payload, verbatim. Every staged
    /// write's response carries a payload here; only [`StagedTagKind::
    /// RawPayload`] outcomes (KV `Incr` / `IncrFloat` / `Cas` / `GetSet`,
    /// which return a computed value rather than an affected-row count) are
    /// expected to be forwarded to the client instead of being reduced to a
    /// tag + count. Empty for a write that answers `RETURNING`.
    pub payload: Vec<u8>,
    /// One `RowsPayload` per staged write that answers `RETURNING`: the rows
    /// it staged, projected per the plan's spec. Empty for every other
    /// write.
    pub returning_rows: Vec<Vec<u8>>,
}

/// The statement a write no transaction can buffer names in its refusal:
/// run it outside the transaction block.
pub(crate) fn non_transactional_write(plan: &PhysicalPlan) -> String {
    match plan.collection() {
        Some(collection) => format!("a non-transactional write to '{collection}'"),
        None => "a non-transactional write".to_owned(),
    }
}

/// Error surfaced by [`route_in_tx_write`]. Kept distinct from
/// `crate::Error::DataPlane` (used elsewhere for data-plane errors that
/// arrive as a genuine `Err` from a dispatch call) because this variant
/// specifically represents a *successful* dispatch whose response carries a
/// logical failure (`Status::Error` + `error_code`) -- the same signal
/// `response_status_to_sqlstate` decodes today. Keeping the two separate
/// lets each protocol's caller reproduce its exact prior mapping: a real
/// dispatch `Err` maps through that protocol's generic error mapper, while a
/// staged-write rejection maps through the precise
/// `ErrorCode` -> wire-format mapping an inline status check applies.
#[derive(Debug)]
pub enum StagingGateError {
    /// The dispatch closure itself returned an error.
    Dispatch(crate::Error),
    /// The dispatch succeeded, but the response reports a logical failure.
    /// `None` when the response carried no `error_code` (an "unknown data
    /// plane error" case).
    Rejected { code: Option<ErrorCode> },
}

/// Route a single physical task through the in-transaction staging gate.
///
/// `dispatch` is invoked ONLY for a stageable write, with a
/// `MetaOp::StageWrite` task wrapping the original plan; it must dispatch
/// that task and return the neutral `crate::Result<Response>` (i.e. the same
/// result a protocol's own single-task dispatch method produces, before any
/// protocol-specific error-to-wire mapping is applied). It is `Fn` because a
/// `ClusterArrayOp::{Put, Delete}` fans out into one staging dispatch per
/// owning vShard.
///
/// `identity` runs the statement: the subqueries of the target's `CHECK`s
/// read with its rights.
pub async fn route_in_tx_write<F, Fut>(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sessions: &SessionStore,
    session_id: SessionId,
    mut task: PhysicalTask,
    dispatch: F,
) -> Result<InTxnRoute, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    if sessions.transaction_state(session_id) != TransactionState::InBlock {
        return Ok(if plan_is_write(&task.plan) {
            InTxnRoute::Autocommit(Box::new(task))
        } else {
            InTxnRoute::Read(Box::new(task))
        });
    }

    if matches!(
        &task.plan,
        PhysicalPlan::Crdt(CrdtOp::Apply { .. } | CrdtOp::ApplyAuthenticated { .. })
    ) {
        return Err(StagingGateError::Dispatch(
            crate::Error::CrdtApplyForbiddenInTransaction,
        ));
    }

    if !plan_requires_txn_buffering(&task.plan) {
        // A write the transaction cannot buffer applies durably at the
        // statement: it survives ROLLBACK, and a version it writes lands
        // above the block's snapshot, so COMMIT will refuse the block on it.
        // It runs outside the block instead.
        if plan_is_write(&task.plan) {
            return Err(StagingGateError::Dispatch(
                crate::Error::NotInTransactionBlock {
                    statement: non_transactional_write(&task.plan),
                },
            ));
        }
        // A read runs at the statement. Stamp the active transaction id onto
        // the task so the Data Plane can check this transaction's staging
        // overlay for read-your-own-writes on point lookups.
        task.txn_id = sessions.tx_id(session_id);
        return Ok(InTxnRoute::Read(Box::new(task)));
    }

    // A distributed array write is a routing wrapper with no Data-Plane
    // handler: it is staged per owning vShard (each shard's own overlay, on
    // that shard's leader) and answers with the summed count, so the
    // cluster path gives the same statement-time contract as the
    // single-node `ArrayOp::{Put, Delete}` stage below.
    if matches!(
        &task.plan,
        PhysicalPlan::ClusterArray(ClusterArrayOp::Put { .. } | ClusterArrayOp::Delete { .. })
    ) {
        return Ok(InTxnRoute::Staged(
            stage_cluster_array_write(state, sessions, session_id, task, dispatch).await?,
        ));
    }

    // Point writes execute at STATEMENT time via the staging overlay (real
    // tag + statement-time constraint errors); the plan is still buffered so
    // COMMIT stays the sole durable apply. Other writes keep buffer + "OK",
    // reshaped first into the per-shard plans COMMIT can replay. A predicate
    // write stages with its prediction, and every write with the edge tasks
    // it derives.
    super::predicted_stage::stage_predicted_write(
        state, identity, sessions, session_id, task, &dispatch,
    )
    .await
}

/// The collection and rejected line count of a staged timeseries ingest
/// whose stage-time preview rejected a line. `None` for every other write.
fn staged_ts_rejections(plan: &PhysicalPlan, payload: &[u8]) -> Option<(String, u64)> {
    let PhysicalPlan::Timeseries(nodedb_physical::physical_plan::TimeseriesOp::Ingest {
        collection,
        ..
    }) = plan
    else {
        return None;
    };
    let rejected =
        crate::control::server::shared::sql::staging_predicates::extract_rejected_count(payload);
    (rejected > 0).then(|| (collection.as_str().to_owned(), rejected))
}

/// Wrap `plan` in a `MetaOp::StageWrite` task addressed to `vshard_id`,
/// carrying the transaction id. Shared by every staging-overlay dispatch: a
/// plain in-transaction write below, and `array_fanout_stage`'s per-shard
/// fan-out of a `ClusterArrayOp::{Put, Delete}`.
///
/// `check_facts` holds the values of the subquery `CHECK`s that judge the
/// rows of `plan`.
pub(super) fn wrap_stage_write(
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    txn_id: Option<TxnId>,
    plan: PhysicalPlan,
    check_facts: Vec<CheckFacts>,
) -> PhysicalTask {
    PhysicalTask {
        tenant_id,
        vshard_id,
        database_id,
        plan: PhysicalPlan::Meta(MetaOp::StageWrite {
            plan: Box::new(plan),
            check_facts,
        }),
        post_set_op: PostSetOp::None,
        txn_id,
    }
}

fn auth_scope<'a>(
    state: &'a SharedState,
    identity: Option<&'a AuthenticatedIdentity>,
    database_id: DatabaseId,
) -> Result<Option<RequestAuthScope<'a>>, StagingGateError> {
    identity
        .map(|id| RequestAuthScope::for_database(id, state.auth_stores(), database_id))
        .transpose()
        .map_err(StagingGateError::Dispatch)
}

fn admit_staging_quota(
    state: &SharedState,
    scope: Option<&RequestAuthScope<'_>>,
    plan: &PhysicalPlan,
) -> Result<(), StagingGateError> {
    if state.metering_config.enabled
        && let Some(scope) = scope
    {
        let info = PlanMeteringInfo::extract(plan);
        admit_quota_for_dispatch(state, scope, &info).map_err(StagingGateError::Dispatch)?;
    }
    Ok(())
}

fn check_and_meter_staged(
    state: &SharedState,
    scope: Option<&RequestAuthScope<'_>>,
    plan: &PhysicalPlan,
    resp: &Response,
) -> Result<(), StagingGateError> {
    if resp.status == Status::Error {
        return Err(StagingGateError::Rejected {
            code: resp.error_code.as_deref().cloned(),
        });
    }
    if let Some(scope) = scope {
        meter_staged_write(state, scope, plan, resp);
    }
    Ok(())
}

fn decode_staged_returning(
    kind: StagedTagKind,
    payload: &[u8],
) -> Result<StagedWriteOutcome, StagingGateError> {
    let reply: crate::data::executor::response_codec::StagedReturningReply =
        zerompk::from_msgpack(payload).map_err(|error| {
            StagingGateError::Dispatch(crate::Error::Internal {
                detail: format!("staged RETURNING reply does not decode: {error}"),
            })
        })?;
    Ok(StagedWriteOutcome {
        kind,
        affected: reply.affected as usize,
        payload: Vec::new(),
        returning_rows: vec![reply.rows],
    })
}

pub(crate) fn not_leader_for_decision(
    vshard_id: VShardId,
    decision: RouteDecision,
) -> crate::Error {
    let leader_node = match decision {
        RouteDecision::Remote { node_id, .. } => node_id,
        RouteDecision::LeaderUnknown { .. }
        | RouteDecision::Broadcast { .. }
        | RouteDecision::Local => 0,
    };
    crate::Error::NotLeader {
        vshard_id,
        leader_node,
        leader_addr: String::new(),
        leader_term: 0,
    }
}

/// Stage a `DocumentOp::BatchInsert` page into `txn_overlays` on the local
/// vShard leader without buffering it in `SessionStore::tx_buffer`.
///
/// The caller owns the transaction-level `DpStagedMarker` recorded once before
/// the first page is dispatched. If leadership moves away from this node, this
/// fails with a retryable `NotLeader` rather than forwarding to a remote node
/// that cannot commit the local single-shard DP marker.
pub(crate) async fn stage_dp_batch_insert<F, Fut>(
    state: &SharedState,
    sessions: &SessionStore,
    session_id: SessionId,
    task: PhysicalTask,
    dispatch: F,
) -> Result<StagedWriteOutcome, StagingGateError>
where
    F: FnOnce(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let PhysicalPlan::Document(DocumentOp::BatchInsert { returning, .. }) = &task.plan else {
        return Err(StagingGateError::Dispatch(crate::Error::Internal {
            detail: format!(
                "stage_dp_batch_insert requires DocumentOp::BatchInsert; got {:?}",
                task.plan
            ),
        }));
    };
    let has_returning = returning.is_some();

    let stage_task = wrap_stage_write(
        task.tenant_id,
        task.vshard_id,
        task.database_id,
        sessions.tx_id(session_id),
        task.plan.clone(),
        // A page stages only into a collection with no subquery `CHECK`.
        Vec::new(),
    );
    let identity = sessions.identity(session_id);
    let scope = auth_scope(state, identity.as_ref(), task.database_id)?;
    admit_staging_quota(state, scope.as_ref(), &task.plan)?;

    let resp = match resolve_leader(&stage_task, state) {
        RouteDecision::Local => dispatch(stage_task)
            .await
            .map_err(StagingGateError::Dispatch)?,
        decision => {
            return Err(StagingGateError::Dispatch(not_leader_for_decision(
                task.vshard_id,
                decision,
            )));
        }
    };

    check_and_meter_staged(state, scope.as_ref(), &task.plan, &resp)?;

    if has_returning {
        return decode_staged_returning(StagedTagKind::Insert, resp.payload.as_ref());
    }
    let affected =
        require_affected_count(resp.payload.as_ref()).map_err(StagingGateError::Dispatch)? as usize;
    Ok(StagedWriteOutcome {
        kind: StagedTagKind::Insert,
        affected,
        payload: resp.payload.as_ref().to_vec(),
        returning_rows: Vec::new(),
    })
}

/// Stage a stageable write into the per-transaction overlay and classify its
/// outcome. [`route_in_tx_write`] calls it.
///
/// Visible to the `session` module so the statement-time MERGE expander
/// ([`super::expander_stage`]) can stage each of the concrete point ops it
/// derives through the exact same overlay-dispatch + buffer path a plain
/// in-transaction point write uses — no separate staging code to drift.
pub(super) async fn stage_write<F, Fut>(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sessions: &SessionStore,
    session_id: SessionId,
    task: PhysicalTask,
    dispatch: F,
) -> Result<StagedWriteOutcome, StagingGateError>
where
    F: FnOnce(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let plan = &task.plan;
    let Some(shape) = stageable_write_shape(plan) else {
        return Err(StagingGateError::Dispatch(crate::Error::Internal {
            detail: format!("stage_write requires a stageable write; got {plan:?}"),
        }));
    };

    let check_facts = resolve_check_facts(state, identity, sessions, session_id, &task)
        .await
        .map_err(StagingGateError::Dispatch)?;
    let stage_task = wrap_stage_write(
        task.tenant_id,
        task.vshard_id,
        task.database_id,
        sessions.tx_id(session_id),
        task.plan.clone(),
        check_facts,
    );

    let metered = sessions.identity(session_id);
    let scope = auth_scope(state, metered.as_ref(), task.database_id)?;
    admit_staging_quota(state, scope.as_ref(), &task.plan)?;

    let resp = match resolve_leader(&stage_task, state) {
        RouteDecision::Local => dispatch(stage_task)
            .await
            .map_err(StagingGateError::Dispatch)?,
        remote => forward_to_leader(
            state,
            remote,
            stage_task,
            &task.plan,
            StatementDeadline::of_statement(state).tokio_instant(),
        )
        .await
        .map_err(StagingGateError::Dispatch)?,
    };

    check_and_meter_staged(state, scope.as_ref(), &task.plan, &resp)?;

    let kind = shape.tag_kind(resp.payload.as_ref());

    if stages_returning(&task.plan) {
        let outcome = decode_staged_returning(kind, resp.payload.as_ref())?;
        sessions.buffer_write(session_id, task);
        return Ok(outcome);
    }

    let affected = if matches!(kind, StagedTagKind::RawPayload | StagedTagKind::Truncate) {
        0
    } else {
        require_affected_count(resp.payload.as_ref()).map_err(StagingGateError::Dispatch)? as usize
    };
    let payload = resp.payload.as_ref().to_vec();
    let ts_rejected = staged_ts_rejections(&task.plan, &payload);

    sessions.buffer_write(session_id, task);
    if let Some((collection, rejected)) = ts_rejected {
        sessions.note_ts_preview_rejected(session_id, rejected);
        super::statement_notice::raise(
            crate::control::server::shared::sql::staging_predicates::rejected_lines_notice(
                &collection,
                rejected,
            ),
        );
    }

    Ok(StagedWriteOutcome {
        kind,
        affected,
        payload,
        returning_rows: Vec::new(),
    })
}

#[cfg(test)]
#[path = "staging_gate_tests.rs"]
mod tests;
