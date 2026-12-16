// SPDX-License-Identifier: BUSL-1.1

//! Resolve + emit the concrete point ops for one in-transaction `MERGE`.
//!
//! A transactional MERGE must not replay the raw `Merge` plan through the
//! legacy passthrough, which writes NOT-MATCHED inserts unsurrogated (never
//! indexed, lost on WAL-only restart, outside the COMMIT undo log). Instead
//! it's resolved at STATEMENT time: stream source pages via
//! `MetaOp::StageSourcePage`, run paged Data-Plane classification
//! (`MetaOp::ClassifyStagedWrite`), assign each inserted row a fresh
//! registered surrogate (reusing the existing one for updates/deletes), then
//! stage the resulting point ops through the normal path — indexed,
//! replicated, undo-tracked, and visible to later statements immediately.
//!
//! Classification reads TARGET as base ∪ overlay via the threaded `txn_id`,
//! so a MERGE reuses the surrogate of a row a prior statement staged.

use nodedb_types::TenantId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::maintenance::clone_materializer::dispatch_on_this_node;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::source_read::{
    ClassifyPageInput, StageSourceInput, dispatch_classify_page, next_stage_id, stage_source_pages,
    staging_gate_to_error,
};
use crate::control::state::SharedState;
use crate::types::VShardId;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::resolve_arms::ResolvedMergeArms;
use crate::control::target_identity::{
    TargetPk, assign_target_surrogates, derive_document_id, require_surrogate, resolve_target_pk,
};

/// Resolve one in-transaction `DocumentOp::Merge` task into the concrete,
/// surrogate-carrying `PointPut` / `PointInsert` / `PointDelete` tasks its three
/// arms expand to, in the join's output order.
///
/// `task.txn_id` must be the active transaction so the RESOLVE pass folds
/// earlier-staged rows. Emitted ops carry the same `txn_id` and a recomputed
/// target vShard (as the `INSERT ... SELECT` expander does). The caller
/// stages + buffers each returned op.
pub(crate) async fn resolve_and_emit_merge_ops(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    task: &PhysicalTask,
) -> crate::Result<Vec<PhysicalTask>> {
    let PhysicalPlan::Document(DocumentOp::Merge {
        target_collection,
        rls_write_check,
        ..
    }) = &task.plan
    else {
        // Callers only pass a `Merge` task; a mismatch is a programmer error.
        return Err(crate::Error::PlanError {
            detail: "resolve_and_emit_merge_ops: non-MERGE task".into(),
        });
    };
    let target_collection = target_collection.clone();
    let rls_write_check = rls_write_check.clone();

    crate::control::security::rls::admit_write_gate_images(
        &rls_write_check,
        std::iter::empty(),
        tenant_id.as_u64(),
        target_collection.as_str(),
        &crate::control::crs_context::crs_context_for(state),
    )?;

    let arms = resolve_merge_arms(state, identity, tenant_id, task).await?;

    // Gate every resolved arm on the target's write policy (post-image for
    // UPDATE/INSERT, pre-image for DELETE): this expansion rewrites the
    // statement past RLS injection, so without this check a governed MERGE
    // launders into ungoverned point writes.
    let bodies = arms
        .updates
        .iter()
        .map(|(_, _, body, _)| body.as_slice())
        .chain(arms.deletes.iter().map(|(_, _, body)| body.as_slice()))
        .chain(arms.inserts.iter().map(|(_, body)| body.as_slice()));
    crate::control::security::rls::admit_write_gate_images(
        &rls_write_check,
        bodies,
        tenant_id.as_u64(),
        target_collection.as_str(),
        &crate::control::crs_context::crs_context_for(state),
    )?;

    let catalog = state.credentials.catalog();
    let target_bare =
        nodedb_types::CollectionKey::from_qualified(task.database_id, &target_collection)?.name();
    let target = catalog
        .get_collection(task.database_id, tenant_id.as_u64(), target_bare)?
        .ok_or_else(|| crate::Error::CollectionNotFound {
            tenant_id,
            collection: target_collection.to_string(),
        })?;
    let target_pk = resolve_target_pk(&target, "MERGE")?;

    let vshard_id = nodedb_types::CollectionKey::from_qualified_str(
        task.database_id,
        target_collection.as_str(),
    )?
    .vshard();
    let mut out: Vec<PhysicalTask> = Vec::new();
    emit_arms(
        state,
        task,
        target_collection.as_str(),
        &target_pk,
        vshard_id,
        arms,
        &mut out,
    )
    .await?;
    Ok(out)
}

/// Stream source pages and run paged `MetaOp::ClassifyStagedWrite`
/// (`stage_direct: false`) on the target's core, decoding all three arms.
async fn resolve_merge_arms(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    task: &PhysicalTask,
) -> crate::Result<ResolvedMergeArms> {
    let PhysicalPlan::Document(
        ref op @ DocumentOp::Merge {
            ref target_collection,
            ref source,
            ref source_join_col,
            ..
        },
    ) = task.plan
    else {
        return Err(crate::Error::PlanError {
            detail: "resolve_merge_arms: resolve on non-MERGE task".into(),
        });
    };
    let txn_id = task.txn_id.ok_or_else(|| crate::Error::Internal {
        detail: "resolve_merge_arms requires active txn_id".into(),
    })?;
    let target_vshard = nodedb_types::CollectionKey::from_qualified_str(
        task.database_id,
        target_collection.as_str(),
    )?
    .vshard();
    let stage_id = next_stage_id();
    let dispatch = |t: PhysicalTask| async move {
        dispatch_on_this_node(
            state,
            t.tenant_id,
            t.database_id,
            t.vshard_id,
            t.plan,
            t.txn_id,
        )
        .await
    };

    stage_source_pages(
        StageSourceInput {
            state,
            identity,
            tenant_id,
            database_id: task.database_id,
            target_vshard,
            txn_id,
            stage_id,
            source,
            source_label: source.label(),
            source_join_col,
            source_read_txn_id: Some(txn_id),
            local_only: false,
        },
        &dispatch,
    )
    .await
    .map_err(staging_gate_to_error)?;

    let max_part_bytes = state.redo_chunks.limits().max_entry_bytes as u64;
    let mut arms = ResolvedMergeArms::default();
    let mut part: u32 = 0;
    loop {
        let page = dispatch_classify_page(
            ClassifyPageInput {
                state,
                tenant_id,
                database_id: task.database_id,
                target_vshard,
                txn_id,
                stage_id,
                op,
                part,
                max_part_bytes,
                stage_direct: false,
                local_only: false,
            },
            &dispatch,
        )
        .await
        .map_err(staging_gate_to_error)?;

        for (doc_id, surrogate, body, old_body, ordinal) in page.updates {
            arms.updates.push((doc_id, surrogate, body, old_body));
            arms.ordinals.updates.push(ordinal);
        }
        for (doc_id, surrogate, body, ordinal) in page.deletes {
            arms.deletes.push((doc_id, Some(surrogate), body));
            arms.ordinals.deletes.push(ordinal);
        }
        for (join_key, body, ordinal) in page.inserts {
            arms.inserts.push((join_key, body));
            arms.ordinals.inserts.push(ordinal);
        }

        if page.eof {
            break;
        }
        part = part.checked_add(1).ok_or_else(|| crate::Error::Internal {
            detail: "ClassifyStagedWrite part overflow".into(),
        })?;
    }
    Ok(arms)
}

/// Rewrite the three resolved arms into concrete point-write tasks appended
/// to `out`. An UPDATE/DELETE arm with no registered surrogate is a hard
/// error — emitting a degraded raw op reproduces the indexing /
/// durability defect this expansion fixes.
async fn emit_arms(
    state: &SharedState,
    task: &PhysicalTask,
    target_collection: &str,
    target_pk: &TargetPk,
    vshard_id: VShardId,
    arms: ResolvedMergeArms,
    out: &mut Vec<PhysicalTask>,
) -> crate::Result<()> {
    let rls_write_check =
        task.plan
            .sole_rls_write_check()
            .ok_or_else(|| crate::Error::PlanError {
                detail: "MERGE expansion carries no write policy".into(),
            })?;
    let delete_write_check = match rls_write_check.decision() {
        // Already decided against the merge's write predicate by
        // `admit_write_gate_images` above; this op removes that same row,
        // and PointDelete cannot carry a live Predicate across replication.
        nodedb_types::WriteGateDecision::Evaluate(_) => {
            nodedb_types::RlsWriteCheck::decided_earlier_in_request()
        }
        nodedb_types::WriteGateDecision::AdmitAll => rls_write_check.clone(),
        nodedb_types::WriteGateDecision::DenyNotInjected => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "write plan for '{target_collection}' reached MERGE emit_arms before RLS \
                     injection ran; this is an internal invariant break, not a policy rejection"
                ),
            });
        }
    };
    // Each arm answers the statement's `RETURNING` from the row it stages,
    // under the target's read policy: an updated or inserted row's new
    // image, a removed row's old image. The rows stage in the join's output
    // order, so they answer in the order PostgreSQL answers them.
    let PhysicalPlan::Document(DocumentOp::Merge {
        returning,
        rls_filters,
        ..
    }) = &task.plan
    else {
        return Err(crate::Error::PlanError {
            detail: "emit_arms: non-MERGE task".into(),
        });
    };
    let ResolvedMergeArms {
        updates,
        deletes,
        inserts,
        ordinals,
    } = arms;
    let mut ordered: Vec<(u64, PhysicalTask)> =
        Vec::with_capacity(updates.len() + deletes.len() + inserts.len());
    for ((_doc_id, surrogate_u32, body, _old_body), ordinal) in
        updates.into_iter().zip(ordinals.updates)
    {
        // The wire surrogate is never absent: every matched MERGE UPDATE row
        // is a storage-keyed row.
        let surrogate = nodedb_types::Surrogate::new(surrogate_u32);
        let document_id = derive_document_id(target_pk, &body, surrogate);
        let pk_bytes = document_id.clone().into_bytes();
        ordered.push((
            ordinal,
            point_task(
                task,
                vshard_id,
                PhysicalPlan::Document(DocumentOp::PointPut {
                    collection: nodedb_types::QualifiedCollection::from_stored(
                        task.database_id,
                        target_collection.to_string(),
                    )?,
                    document_id,
                    value: body,
                    surrogate,
                    pk_bytes,
                    returning: returning.clone(),
                    rls_filters: rls_filters.clone(),
                    rls_write_check: rls_write_check.clone(),
                    resolved_sum_targets: Vec::new(),
                    // The planner refuses a MERGE that names a valid-time
                    // column, so an updated row keeps its interval.
                    valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
                    expected_version: None,
                }),
            ),
        ));
    }

    // Every inserted row's surrogate in one batch at the target's home.
    let insert_bodies: Vec<&[u8]> = inserts.iter().map(|(_, body)| body.as_slice()).collect();
    let insert_surrogates = assign_target_surrogates(
        state,
        nodedb_types::CollectionKey::from_qualified_str(task.database_id, target_collection)?,
        task.tenant_id,
        target_pk,
        &insert_bodies,
    )
    .await?;
    for (((_join_key, body), surrogate), ordinal) in inserts
        .into_iter()
        .zip(insert_surrogates)
        .zip(ordinals.inserts)
    {
        let document_id = derive_document_id(target_pk, &body, surrogate);
        ordered.push((
            ordinal,
            point_task(
                task,
                vshard_id,
                PhysicalPlan::Document(DocumentOp::PointInsert {
                    collection: nodedb_types::QualifiedCollection::from_stored(
                        task.database_id,
                        target_collection.to_string(),
                    )?,
                    document_id,
                    value: body,
                    if_absent: false,
                    surrogate,
                    returning: returning.clone(),
                    rls_filters: rls_filters.clone(),
                    rls_write_check: rls_write_check.clone(),
                    resolved_sum_targets: Vec::new(),
                    deferred_sum_targets: Vec::new(),
                    // The planner refuses a MERGE that names a valid-time
                    // column, so an inserted row is valid for all time.
                    valid_time: nodedb_physical::physical_plan::ValidTimeBounds::ALL_TIME,
                }),
            ),
        ));
    }

    for ((doc_id, surrogate_u32, body), ordinal) in deletes.into_iter().zip(ordinals.deletes) {
        let surrogate = require_surrogate(surrogate_u32, &doc_id, "MERGE")?;
        let document_id = derive_document_id(target_pk, &body, surrogate);
        let pk_bytes = document_id.clone().into_bytes();
        ordered.push((
            ordinal,
            point_task(
                task,
                vshard_id,
                PhysicalPlan::Document(DocumentOp::PointDelete {
                    collection: nodedb_types::QualifiedCollection::from_stored(
                        task.database_id,
                        target_collection.to_string(),
                    )?,
                    document_id,
                    surrogate: Some(surrogate),
                    pk_bytes,
                    returning: returning.clone(),
                    rls_filters: rls_filters.clone(),
                    // Stamped `DecidedEarlierInRequest` when a predicate applied
                    // (already checked by `admit_write_gate_images` above), or kept
                    // as the original non-predicate check; never launders `PendingInjection`.
                    rls_write_check: delete_write_check.clone(),
                    resolved_sum_targets: Vec::new(),
                }),
            ),
        ));
    }
    // Stable: rows of one ordinal keep their arm order.
    ordered.sort_by_key(|(ordinal, _)| *ordinal);
    out.extend(ordered.into_iter().map(|(_, op)| op));
    Ok(())
}

/// Build a concrete point-write task carrying the staged transaction's identity
/// (`txn_id`) so it commits inside the same COMMIT batch as its siblings.
fn point_task(task: &PhysicalTask, vshard_id: VShardId, plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: task.tenant_id,
        vshard_id,
        database_id: task.database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: task.txn_id,
    }
}

#[cfg(test)]
#[path = "expand_staged_merge_tests.rs"]
mod tests;
