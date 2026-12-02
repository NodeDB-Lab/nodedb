// SPDX-License-Identifier: BUSL-1.1

//! Paged Data-Plane staging driver and eligibility gate for eligible
//! autocommit `UPDATE ... FROM` statements.

use std::future::Future;
use std::sync::Arc;

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_physical::physical_plan::{DocumentOp, RowSource};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::CollectionKey;

use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::server::shared::returning::StagedReturningBudget;
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::server::shared::session::staging_gate::{
    StagedTagKind, StagedWriteOutcome, StagingGateError,
};
use crate::control::server::shared::txn_route::TxnTaskContext;
use crate::control::source_read::{
    ClassifyPageInput, StageSourceInput, can_stage_collection_dml_dp, dispatch_classify_page,
    next_stage_id, stage_source_pages,
};
use crate::control::trigger::DmlEvent;

/// Return `true` when an in-transaction `DocumentOp::UpdateFromJoin` satisfies
/// all invariants required to stage directly on the Data Plane via
/// `MetaOp::StageSourcePage` + `MetaOp::ClassifyStagedWrite`.
pub(crate) fn can_stage_update_from_join_dp(
    ctx: &TxnTaskContext<'_>,
    task: &PhysicalTask,
) -> crate::Result<bool> {
    let PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection,
        source_rows: None,
        ..
    }) = &task.plan
    else {
        return Ok(false);
    };
    can_stage_collection_dml_dp(ctx, task, target_collection, &[DmlEvent::Update])
}

/// Stream source batches to the target core and classify `UPDATE ... FROM`
/// directly into Data-Plane `txn_overlays`.
pub(crate) async fn stage_update_from_join_paged<F, Fut>(
    ctx: &TxnTaskContext<'_>,
    task: PhysicalTask,
    dispatch: F,
) -> Result<StagedWriteOutcome, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let PhysicalPlan::Document(
        ref op @ DocumentOp::UpdateFromJoin {
            ref target_collection,
            ref source,
            ref source_join_col,
            ref returning,
            source_rows: None,
            ..
        },
    ) = task.plan
    else {
        return Err(StagingGateError::Dispatch(crate::Error::Internal {
            detail: format!(
                "stage_update_from_join_paged requires unresolved DocumentOp::UpdateFromJoin; got {:?}",
                task.plan
            ),
        }));
    };

    let target_vshard = CollectionKey::from_qualified(task.database_id, target_collection)
        .map_err(|e| StagingGateError::Dispatch(crate::Error::from(e)))?
        .vshard();

    let sessions = ctx.txn.sessions;
    let session_id = ctx.txn.session_id;
    let txn_id = sessions.tx_id(session_id).ok_or_else(|| {
        StagingGateError::Dispatch(crate::Error::Internal {
            detail: "stage_update_from_join_paged requires an active transaction".into(),
        })
    })?;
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
            detail: "failed to record DP-staged marker: session is not in an active transaction \
                     block"
                .into(),
        }));
    }

    let stage_id = next_stage_id();
    let source_read_txn_id = if matches!(source, RowSource::DocumentPages(_)) {
        None
    } else {
        Some(txn_id)
    };
    stage_source_pages(
        StageSourceInput {
            state: ctx.state,
            identity: ctx.identity,
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            target_vshard,
            txn_id,
            stage_id,
            source,
            source_label: source.label(),
            source_join_col,
            source_read_txn_id,
            local_only: true,
        },
        &dispatch,
    )
    .await?;

    let mut budget = returning
        .as_ref()
        .map(|_| StagedReturningBudget::new(&ctx.state.tuning.network));
    let max_part_bytes = ctx.state.redo_chunks.limits().max_entry_bytes as u64;
    let mut part: u32 = 0;
    let mut affected = 0usize;
    let mut returning_rows: Vec<Vec<u8>> = Vec::new();
    loop {
        let page = dispatch_classify_page(
            ClassifyPageInput {
                state: ctx.state,
                tenant_id: task.tenant_id,
                database_id: task.database_id,
                target_vshard,
                txn_id,
                stage_id,
                op,
                part,
                max_part_bytes,
                stage_direct: true,
                local_only: true,
            },
            &dispatch,
        )
        .await?;
        affected = affected.saturating_add(page.direct_affected as usize);
        if let Some(b) = budget.as_mut() {
            for rows in page.direct_returning {
                b.admit(&rows).map_err(StagingGateError::Dispatch)?;
                returning_rows.push(rows);
            }
        }
        if page.eof {
            break;
        }
        part = part.checked_add(1).ok_or_else(|| {
            StagingGateError::Dispatch(crate::Error::Internal {
                detail: "ClassifyStagedWrite part overflow".into(),
            })
        })?;
    }

    if returning.is_some() && returning_rows.is_empty() {
        returning_rows.push(Vec::new());
    }

    Ok(StagedWriteOutcome {
        kind: StagedTagKind::UpdateFromJoin,
        affected,
        payload: Vec::new(),
        returning_rows,
    })
}

#[cfg(test)]
#[path = "stage_paged_tests.rs"]
mod tests;
