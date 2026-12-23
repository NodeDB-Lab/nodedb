// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane source streaming (`MetaOp::StageSourcePage`) and paged
//! Data-Plane classification (`MetaOp::ClassifyStagedWrite`) drivers shared by
//! `MERGE` and `UPDATE ... FROM` across paged-DP and explicit-txn paths.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_physical::physical_plan::{DocumentOp, MetaOp, RowSource, StagedClassifyPage};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{CloneStatus, CollectionKey, DatabaseId, QualifiedCollection, TenantId};

use crate::bridge::envelope::{PhysicalPlan, Response, Status};
use crate::control::gateway::RouteDecision;
use crate::control::gateway::live_leaders::resolve_live_decision;
use crate::control::planner::calvin::{read_vshards_of, writes_sequenced_graph};
use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerExecutionMode, TriggerGranularity, TriggerTiming,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::check_constraint::tasks_write_subquery_checked_row;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::server::shared::session::leader_forward::{forward_to_leader, resolve_leader};
use crate::control::server::shared::session::staging_gate::{
    StagingGateError, not_leader_for_decision,
};
use crate::control::server::shared::txn_route::TxnTaskContext;
use crate::control::source_read::{SourceReadContext, SourceReader};
use crate::control::state::SharedState;
use crate::control::trigger::DmlEvent;
use crate::types::{TxnId, VShardId};

static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(1);

/// Allocate a process-unique monotonic `stage_id` scoping one statement's
/// `StageSourcePage` and `ClassifyStagedWrite` messages within `(txn_id, stage_id)`.
pub(crate) fn next_stage_id() -> u64 {
    NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed)
}

/// Inputs for [`stage_source_pages`].
pub(crate) struct StageSourceInput<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub target_vshard: VShardId,
    pub txn_id: TxnId,
    pub stage_id: u64,
    pub source: &'a RowSource,
    pub source_label: &'a str,
    pub source_join_col: &'a str,
    pub source_read_txn_id: Option<TxnId>,
    /// Refuse with `NotLeader` if leadership leaves this node rather than
    /// forwarding remotely (`true` for single-shard DP-staged txns).
    pub local_only: bool,
}

/// Dispatch one vshard-scoped staging [`MetaOp`] task to the target vShard's
/// leader (locally via `dispatch` when leader, or forwarded remotely when
/// `!local_only`).
pub(crate) async fn dispatch_meta_to_leader<F, Fut>(
    state: &SharedState,
    meta_task: PhysicalTask,
    version_plan: &PhysicalPlan,
    local_only: bool,
    dispatch: &F,
) -> Result<Response, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let resp = match resolve_leader(&meta_task, state) {
        RouteDecision::Local => dispatch(meta_task)
            .await
            .map_err(StagingGateError::Dispatch)?,
        decision if local_only => {
            return Err(StagingGateError::Dispatch(not_leader_for_decision(
                meta_task.vshard_id,
                decision,
            )));
        }
        remote => forward_to_leader(
            state,
            remote,
            meta_task,
            version_plan,
            StatementDeadline::of_statement(state).tokio_instant(),
        )
        .await
        .map_err(StagingGateError::Dispatch)?,
    };
    if resp.status == Status::Error {
        return Err(StagingGateError::Rejected {
            code: resp.error_code.as_deref().cloned(),
        });
    }
    Ok(resp)
}

/// Stream batches from `input.source` directly to the target core via
/// `MetaOp::StageSourcePage` without buffering the whole source on the
/// Control Plane. Returns the total number of source rows staged.
pub(crate) async fn stage_source_pages<F, Fut>(
    input: StageSourceInput<'_>,
    dispatch: &F,
) -> Result<u64, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let mut reader = SourceReader::new(input.source).map_err(StagingGateError::Dispatch)?;
    let source_ctx = SourceReadContext {
        state: input.state,
        identity: input.identity,
        tenant_id: input.tenant_id,
        database_id: input.database_id,
        txn_id: input.source_read_txn_id,
    };
    let mut page_index: u32 = 0;
    let mut total_rows: u64 = 0;
    while let Some(rows) = reader
        .next_batch(&source_ctx)
        .await
        .map_err(StagingGateError::Dispatch)?
    {
        if batch_is_empty(&rows) {
            continue;
        }
        let batch_len = rows.len() as u64;
        let meta_plan = PhysicalPlan::Meta(MetaOp::StageSourcePage {
            txn_id: input.txn_id,
            stage_id: input.stage_id,
            source_label: input.source_label.to_owned(),
            join_col: input.source_join_col.to_owned(),
            page_index,
            rows,
        });
        let meta_task = PhysicalTask {
            tenant_id: input.tenant_id,
            vshard_id: input.target_vshard,
            database_id: input.database_id,
            plan: meta_plan.clone(),
            post_set_op: PostSetOp::None,
            txn_id: Some(input.txn_id),
        };
        dispatch_meta_to_leader(
            input.state,
            meta_task,
            &meta_plan,
            input.local_only,
            dispatch,
        )
        .await?;
        page_index = page_index.checked_add(1).ok_or_else(|| {
            StagingGateError::Dispatch(crate::Error::Internal {
                detail: "StageSourcePage page_index overflow".into(),
            })
        })?;
        total_rows = total_rows.saturating_add(batch_len);
    }
    Ok(total_rows)
}

fn batch_is_empty(rows: &[Vec<u8>]) -> bool {
    rows.is_empty()
}

/// Inputs for [`dispatch_classify_page`].
pub(crate) struct ClassifyPageInput<'a> {
    pub state: &'a SharedState,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub target_vshard: VShardId,
    pub txn_id: TxnId,
    pub stage_id: u64,
    pub op: &'a DocumentOp,
    pub part: u32,
    pub max_part_bytes: u64,
    pub stage_direct: bool,
    pub local_only: bool,
}

/// Fetch one page (`part = 0, 1, ...`) of `MetaOp::ClassifyStagedWrite`.
pub(crate) async fn dispatch_classify_page<F, Fut>(
    input: ClassifyPageInput<'_>,
    dispatch: &F,
) -> Result<StagedClassifyPage, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let version_plan = PhysicalPlan::Document(input.op.clone());
    let meta_plan = PhysicalPlan::Meta(MetaOp::ClassifyStagedWrite {
        txn_id: input.txn_id,
        stage_id: input.stage_id,
        op: Box::new(input.op.clone()),
        part: input.part,
        max_part_bytes: input.max_part_bytes,
        stage_direct: input.stage_direct,
    });
    let meta_task = PhysicalTask {
        tenant_id: input.tenant_id,
        vshard_id: input.target_vshard,
        database_id: input.database_id,
        plan: meta_plan,
        post_set_op: PostSetOp::None,
        txn_id: Some(input.txn_id),
    };
    let resp = dispatch_meta_to_leader(
        input.state,
        meta_task,
        &version_plan,
        input.local_only,
        dispatch,
    )
    .await?;
    zerompk::from_msgpack(resp.payload.as_ref()).map_err(|e| {
        StagingGateError::Dispatch(crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("decode StagedClassifyPage: {e}"),
        })
    })
}

/// Convert [`StagingGateError`] into [`crate::Error`] for non-gate expanders.
pub(crate) fn staging_gate_to_error(err: StagingGateError) -> crate::Error {
    match err {
        StagingGateError::Dispatch(e) => e,
        StagingGateError::Rejected { code: Some(code) } => crate::Error::DataPlane(code),
        StagingGateError::Rejected { code: None } => crate::Error::Internal {
            detail: "staged source dispatch rejected with unknown data plane error".into(),
        },
    }
}

/// Shared eligibility gate for direct Data-Plane paged staging on
/// `target_collection` (`MERGE` and `UPDATE ... FROM`).
pub(crate) fn can_stage_collection_dml_dp(
    ctx: &TxnTaskContext<'_>,
    task: &PhysicalTask,
    target_collection: &QualifiedCollection,
    trigger_events: &[DmlEvent],
) -> crate::Result<bool> {
    if !ctx.single_statement_implicit {
        return Ok(false);
    }
    // A page carries no values for a subquery `CHECK`. Each point write does.
    if tasks_write_subquery_checked_row(ctx.state, std::slice::from_ref(task))? {
        return Ok(false);
    }

    let target_key = CollectionKey::from_qualified(task.database_id, target_collection)?;
    let target_vshard = target_key.vshard();
    if !matches!(
        resolve_live_decision(ctx.state, target_vshard.as_u32()),
        RouteDecision::Local
    ) {
        return Ok(false);
    }

    let sessions = ctx.txn.sessions;
    let session_id = ctx.txn.session_id;
    let buffered = sessions.buffered_tasks(session_id);
    if writes_sequenced_graph(&buffered) || buffered.iter().any(|t| t.vshard_id != target_vshard) {
        return Ok(false);
    }
    if sessions
        .dp_staged_markers(session_id)
        .iter()
        .any(|m| m.vshard_id != target_vshard)
    {
        return Ok(false);
    }
    let read_vshards = read_vshards_of(&sessions.read_set(session_id))?;
    if read_vshards.iter().any(|&v| v != target_vshard.as_u32()) {
        return Ok(false);
    }

    let bare = target_key.name();
    if ctx.fire_triggers {
        let check_name = |name: &str, event| {
            ctx.state
                .trigger_registry
                .get_matching(task.database_id, task.tenant_id.as_u64(), name, event)
                .into_iter()
                .any(|t| is_joined_row_trigger(&t))
        };
        for &event in trigger_events {
            if check_name(target_collection.as_str(), event)
                || (bare != target_collection.as_str() && check_name(bare, event))
            {
                return Ok(false);
            }
        }
    }

    let catalog = ctx.state.credentials.catalog();
    if let Some(coll) = catalog.get_collection(task.database_id, task.tenant_id.as_u64(), bare)? {
        if coll.cloned_from.is_some() && is_shadowed_clone(coll.clone_status) {
            return Ok(false);
        }
        if coll.period_lock.is_some() || coll.has_implicit_edges {
            return Ok(false);
        }
    }

    let schema_version = ctx.state.schema_version.current();
    Ok(ctx
        .state
        .materialized_sum_index
        .bindings_for_source(
            catalog,
            schema_version,
            task.database_id,
            task.tenant_id,
            bare,
        )?
        .is_none())
}

fn is_shadowed_clone(status: CloneStatus) -> bool {
    match status {
        CloneStatus::Materialized => false,
        CloneStatus::Shadowed | CloneStatus::Materializing { .. } => true,
    }
}

fn is_joined_row_trigger(trigger: &StoredTrigger) -> bool {
    match trigger.timing {
        TriggerTiming::Before | TriggerTiming::InsteadOf => {
            trigger.granularity == TriggerGranularity::Row
        }
        TriggerTiming::After => {
            trigger.execution_mode == TriggerExecutionMode::Sync
                && trigger.granularity == TriggerGranularity::Row
        }
    }
}
