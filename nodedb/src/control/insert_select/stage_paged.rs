// SPDX-License-Identifier: BUSL-1.1

//! Paged Data-Plane staging driver and eligibility gate for eligible
//! autocommit `INSERT ... SELECT` statements.
//!
//! An eligible autocommit `INSERT ... SELECT` runs in a single-statement
//! implicit transaction, streams source batches directly via `SourceReader`,
//! assigns target surrogates per batch, and stages each page via
//! `DocumentOp::BatchInsert` into `txn_overlays` with one `DpStagedMarker` on
//! the session (avoiding `tx_buffer` bloat and full-source Control-Plane
//! buffering). Any constraint, policy, limit, or dispatch failure rolls back the
//! implicit transaction cleanly, dropping every staged page.

use std::future::Future;
use std::sync::Arc;

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_physical::physical_plan::{DocumentOp, RowSource, ValidTimeBounds};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{CloneStatus, CollectionKey, RlsWriteCheck, Surrogate};

use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::gateway::RouteDecision;
use crate::control::gateway::live_leaders::resolve_live_decision;
use crate::control::insert_select::copy_rows::{assign_page_rows, resolve_copy_spec};
use crate::control::planner::calvin::{read_vshards_of, writes_sequenced_graph};
use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerExecutionMode, TriggerGranularity, TriggerTiming,
};
use crate::control::server::shared::check_constraint::tasks_write_subquery_checked_row;
use crate::control::server::shared::returning::StagedReturningBudget;
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::server::shared::session::staging_gate::{
    StagedTagKind, StagedWriteOutcome, StagingGateError, stage_dp_batch_insert,
};
use crate::control::server::shared::txn_route::TxnTaskContext;
use crate::control::source_read::{SourceReadContext, SourceReader};
use crate::control::trigger::DmlEvent;

/// Return `true` when an in-transaction `DocumentOp::InsertSelect` satisfies all
/// invariants required to stream pages directly into Data-Plane `txn_overlays`.
pub(crate) fn can_stage_insert_select_dp(
    ctx: &TxnTaskContext<'_>,
    task: &PhysicalTask,
) -> crate::Result<bool> {
    if !ctx.single_statement_implicit {
        return Ok(false);
    }
    let PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection, ..
    }) = &task.plan
    else {
        return Ok(false);
    };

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
    if ctx.fire_triggers
        && has_joined_row_insert_trigger(
            ctx,
            task.database_id,
            task.tenant_id.as_u64(),
            target_collection.as_str(),
            bare,
        )
    {
        return Ok(false);
    }

    let catalog = ctx.state.credentials.catalog();
    if let Some(coll) = catalog.get_collection(task.database_id, task.tenant_id.as_u64(), bare)? {
        if coll.cloned_from.is_some() && is_shadowed_clone(coll.clone_status) {
            return Ok(false);
        }
        if coll.period_lock.is_some() {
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

fn has_joined_row_insert_trigger(
    ctx: &TxnTaskContext<'_>,
    database_id: crate::types::DatabaseId,
    tenant_id: u64,
    qualified: &str,
    bare: &str,
) -> bool {
    let check_name = |name: &str| {
        ctx.state
            .trigger_registry
            .get_matching(database_id, tenant_id, name, DmlEvent::Insert)
            .into_iter()
            .any(|t| is_joined_row_trigger(&t))
    };
    check_name(qualified) || (bare != qualified && check_name(bare))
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

/// Stream an eligible `DocumentOp::InsertSelect` page by page directly into the
/// Data-Plane transaction overlay without accumulating rows in Control-Plane
/// memory or buffering per-row `PhysicalTask`s in `SessionStore::tx_buffer`.
pub(crate) async fn stage_insert_select_paged<F, Fut>(
    ctx: &TxnTaskContext<'_>,
    task: PhysicalTask,
    dispatch: F,
) -> Result<StagedWriteOutcome, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection,
        source,
        returning,
        rls_filters,
    }) = task.plan
    else {
        return Err(StagingGateError::Dispatch(crate::Error::Internal {
            detail: format!(
                "stage_insert_select_paged requires DocumentOp::InsertSelect; got {:?}",
                task.plan
            ),
        }));
    };

    let target_vshard = CollectionKey::from_qualified(task.database_id, &target_collection)
        .map_err(|e| StagingGateError::Dispatch(crate::Error::from(e)))?
        .vshard();
    let copy_spec = resolve_copy_spec(
        ctx.state,
        task.tenant_id,
        task.database_id,
        target_collection.as_str(),
    )
    .map_err(StagingGateError::Dispatch)?;

    let sessions = ctx.txn.sessions;
    let session_id = ctx.txn.session_id;
    let mut reader = SourceReader::new(&source).map_err(StagingGateError::Dispatch)?;
    // Base-only cursor reads on `DocumentPages` keep scans paginated (`limit =
    // count`) instead of collapsing into `usize::MAX`; `single_statement_implicit`
    // ensures no prior writes sit in the overlay before page 1.
    let source_ctx = SourceReadContext {
        state: ctx.state,
        identity: ctx.identity,
        tenant_id: task.tenant_id,
        database_id: task.database_id,
        txn_id: if matches!(source, RowSource::DocumentPages(_)) {
            None
        } else {
            sessions.tx_id(session_id)
        },
    };

    let mut budget = returning
        .as_ref()
        .map(|_| StagedReturningBudget::new(&ctx.state.tuning.network));
    let mut recorded_marker = false;
    let mut affected = 0usize;
    let mut returning_rows: Vec<Vec<u8>> = Vec::new();

    while let Some(batch) = reader
        .next_batch(&source_ctx)
        .await
        .map_err(StagingGateError::Dispatch)?
    {
        if batch.is_empty() {
            continue;
        }
        if !recorded_marker {
            let marker = DpStagedMarker {
                vshard_id: target_vshard,
                database_id: task.database_id,
                collection: target_collection.clone(),
                incarnation_kind: IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: true,
                lease_scope: Some(Arc::clone(ctx.lease_scope)),
            };
            if !sessions.record_dp_staged(session_id, marker) {
                return Err(StagingGateError::Dispatch(crate::Error::Internal {
                    detail: "failed to record DP-staged marker: session is not in an active \
                             transaction block"
                        .into(),
                }));
            }
            recorded_marker = true;
        }

        let assigned = assign_page_rows(
            ctx.state,
            task.tenant_id,
            task.database_id,
            target_collection.as_str(),
            &copy_spec,
            batch,
        )
        .await
        .map_err(StagingGateError::Dispatch)?;
        let mut documents: Vec<(String, Vec<u8>)> = Vec::with_capacity(assigned.len());
        let mut surrogates: Vec<Surrogate> = Vec::with_capacity(assigned.len());
        for (doc_id, body, surrogate) in assigned {
            documents.push((doc_id, body));
            surrogates.push(surrogate);
        }
        let valid_times = vec![ValidTimeBounds::ALL_TIME; documents.len()];
        let page_task = PhysicalTask {
            tenant_id: task.tenant_id,
            vshard_id: target_vshard,
            database_id: task.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection: target_collection.clone(),
                documents,
                if_absent: false,
                surrogates,
                returning: returning.clone(),
                rls_filters: rls_filters.clone(),
                resolved_sum_targets: Vec::new(),
                deferred_sum_targets: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                valid_times,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };

        let outcome =
            stage_dp_batch_insert(ctx.state, sessions, session_id, page_task, &dispatch).await?;
        affected += outcome.affected;
        if let Some(budget) = budget.as_mut() {
            for rows in &outcome.returning_rows {
                budget.admit(rows).map_err(StagingGateError::Dispatch)?;
            }
            returning_rows.extend(outcome.returning_rows);
        }
    }

    if returning.is_some() && returning_rows.is_empty() {
        returning_rows.push(Vec::new());
    }

    Ok(StagedWriteOutcome {
        kind: StagedTagKind::Insert,
        affected,
        payload: Vec::new(),
        returning_rows,
    })
}

#[cfg(test)]
#[path = "stage_paged_tests.rs"]
mod tests;
