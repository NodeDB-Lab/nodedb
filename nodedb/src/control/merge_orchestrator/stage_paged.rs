// SPDX-License-Identifier: BUSL-1.1

//! Paged Data-Plane staging driver and eligibility gate for eligible
//! autocommit `MERGE` statements.

use std::future::Future;
use std::sync::Arc;

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_physical::physical_plan::document::merge_types::MergeActionOp;
use nodedb_physical::physical_plan::{DocumentOp, RowSource, ValidTimeBounds};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{CollectionKey, Surrogate};

use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::server::shared::session::staging_gate::{
    StagedTagKind, StagedWriteOutcome, StagingGateError, stage_dp_batch_insert,
};
use crate::control::server::shared::txn_route::TxnTaskContext;
use crate::control::source_read::{
    ClassifyPageInput, StageSourceInput, can_stage_collection_dml_dp, dispatch_classify_page,
    next_stage_id, stage_source_pages,
};
use crate::control::target_identity::{
    assign_target_surrogates, derive_document_id, resolve_target_pk,
};
use crate::control::trigger::DmlEvent;

/// Return `true` when an in-transaction `DocumentOp::Merge` satisfies all
/// invariants required to stage directly on the Data Plane via
/// `MetaOp::StageSourcePage` + `MetaOp::ClassifyStagedWrite`.
///
/// `MERGE ... RETURNING` preserves exact source-join output order across
/// updates, deletes, and inserts, so it uses `expand_staged_merge` instead.
pub(crate) fn can_stage_merge_dp(
    ctx: &TxnTaskContext<'_>,
    task: &PhysicalTask,
) -> crate::Result<bool> {
    let PhysicalPlan::Document(DocumentOp::Merge {
        target_collection,
        returning,
        resolved_inserts: None,
        ..
    }) = &task.plan
    else {
        return Ok(false);
    };
    if returning.is_some() {
        return Ok(false);
    }
    can_stage_collection_dml_dp(
        ctx,
        task,
        target_collection,
        &[DmlEvent::Insert, DmlEvent::Update, DmlEvent::Delete],
    )
}

/// Stream source batches to the target core, classify `MERGE` directly into
/// Data-Plane `txn_overlays`, and batch-insert paged `NOT MATCHED` rows.
pub(crate) async fn stage_merge_paged<F, Fut>(
    ctx: &TxnTaskContext<'_>,
    task: PhysicalTask,
    dispatch: F,
) -> Result<StagedWriteOutcome, StagingGateError>
where
    F: Fn(PhysicalTask) -> Fut,
    Fut: Future<Output = crate::Result<Response>>,
{
    let PhysicalPlan::Document(
        ref op @ DocumentOp::Merge {
            ref target_collection,
            ref source,
            ref source_join_col,
            ref clauses,
            returning: None,
            ref rls_write_check,
            resolved_inserts: None,
            ..
        },
    ) = task.plan
    else {
        return Err(StagingGateError::Dispatch(crate::Error::Internal {
            detail: format!(
                "stage_merge_paged requires unresolved DocumentOp::Merge without RETURNING; got {:?}",
                task.plan
            ),
        }));
    };

    let target_key = CollectionKey::from_qualified(task.database_id, target_collection)
        .map_err(|e| StagingGateError::Dispatch(crate::Error::from(e)))?;
    let target_vshard = target_key.vshard();
    let catalog = ctx.state.credentials.catalog();
    let target = catalog
        .get_collection(task.database_id, task.tenant_id.as_u64(), target_key.name())
        .map_err(StagingGateError::Dispatch)?
        .ok_or_else(|| {
            StagingGateError::Dispatch(crate::Error::CollectionNotFound {
                tenant_id: task.tenant_id,
                collection: target_collection.to_string(),
            })
        })?;
    let target_pk = resolve_target_pk(&target, "MERGE").map_err(StagingGateError::Dispatch)?;

    let sessions = ctx.txn.sessions;
    let session_id = ctx.txn.session_id;
    let txn_id = sessions.tx_id(session_id).ok_or_else(|| {
        StagingGateError::Dispatch(crate::Error::Internal {
            detail: "stage_merge_paged requires an active transaction".into(),
        })
    })?;
    let adds_storage = clauses
        .iter()
        .any(|c| !matches!(c.action, MergeActionOp::Delete | MergeActionOp::DoNothing));
    let marker = DpStagedMarker {
        vshard_id: target_vshard,
        database_id: task.database_id,
        collection: target_collection.clone(),
        incarnation_kind: IncarnationKind::Collection,
        sum_targets: Vec::new(),
        adds_storage,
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

    let max_part_bytes = ctx.state.redo_chunks.limits().max_entry_bytes as u64;
    let mut part: u32 = 0;
    let mut affected = 0usize;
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

        if !page.inserts.is_empty() {
            let bodies: Vec<&[u8]> = page.inserts.iter().map(|(_, b, _)| b.as_slice()).collect();
            let surrogates = assign_target_surrogates(
                ctx.state,
                target_key,
                task.tenant_id,
                &target_pk,
                &bodies,
            )
            .await
            .map_err(StagingGateError::Dispatch)?;
            let mut documents = Vec::with_capacity(page.inserts.len());
            let mut sur_out: Vec<Surrogate> = Vec::with_capacity(page.inserts.len());
            for ((_join_key, body, _ord), surrogate) in page.inserts.into_iter().zip(surrogates) {
                let doc_id = derive_document_id(&target_pk, &body, surrogate);
                documents.push((doc_id, body));
                sur_out.push(surrogate);
            }
            let valid_times = vec![ValidTimeBounds::ALL_TIME; documents.len()];
            let insert_task = PhysicalTask {
                tenant_id: task.tenant_id,
                vshard_id: target_vshard,
                database_id: task.database_id,
                plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
                    collection: target_collection.clone(),
                    documents,
                    if_absent: false,
                    surrogates: sur_out,
                    returning: None,
                    rls_filters: Vec::new(),
                    resolved_sum_targets: Vec::new(),
                    deferred_sum_targets: Vec::new(),
                    rls_write_check: rls_write_check.clone(),
                    valid_times,
                }),
                post_set_op: PostSetOp::None,
                txn_id: None,
            };
            let batch_outcome =
                stage_dp_batch_insert(ctx.state, sessions, session_id, insert_task, &dispatch)
                    .await?;
            affected = affected.saturating_add(batch_outcome.affected);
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

    Ok(StagedWriteOutcome {
        kind: StagedTagKind::Merge,
        affected,
        payload: Vec::new(),
        returning_rows: Vec::new(),
    })
}

#[cfg(test)]
#[path = "stage_paged_tests.rs"]
mod tests;
