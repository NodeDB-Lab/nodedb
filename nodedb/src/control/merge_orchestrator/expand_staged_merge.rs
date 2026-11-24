// SPDX-License-Identifier: BUSL-1.1

//! Resolve + emit the concrete point ops for one in-transaction `MERGE`.
//!
//! A transactional MERGE must not replay the raw `Merge` plan through the
//! legacy passthrough, which writes NOT-MATCHED inserts unsurrogated (never
//! indexed, lost on WAL-only restart, outside the COMMIT undo log). Instead
//! it's resolved at STATEMENT time: ship source rows, dispatch the shared
//! Data-Plane RESOLVE pass, assign each inserted row a fresh registered
//! surrogate (reusing the existing one for updates/deletes), then stage the
//! resulting point ops through the normal path — indexed, replicated,
//! undo-tracked, and visible to later statements immediately.
//!
//! The RESOLVE pass reads TARGET as base ∪ overlay via the threaded `txn_id`,
//! so a MERGE reuses the surrogate of a row a prior statement staged.
//! Mirrors [`super::orchestrator::run_merge`]'s autocommit identity
//! derivation via shared [`crate::control::target_identity`].

use nodedb_types::TenantId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::maintenance::clone_materializer::dispatch_local;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::source_read::{SourceReadContext, read_source_rows};
use crate::control::state::SharedState;
use crate::types::VShardId;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::resolve_arms::{ResolvedMergeArms, decode_resolve};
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

    let arms = resolve_merge_arms(state, identity, tenant_id, task).await?;

    // Gate every resolved arm on the target's write policy (post-image for
    // UPDATE/INSERT, pre-image for DELETE): this expansion rewrites the
    // statement past RLS injection, so without this check a governed MERGE
    // launders into ungoverned point writes.
    if let nodedb_types::WriteGateDecision::Evaluate(predicate) = rls_write_check.decision() {
        let bodies = arms
            .updates
            .iter()
            .map(|(_, _, body, _)| body)
            .chain(arms.deletes.iter().map(|(_, _, body)| body))
            .chain(arms.inserts.iter().map(|(_, body)| body));
        for body in bodies {
            crate::control::security::rls::admit_compiled_write_image(
                predicate,
                body,
                tenant_id.as_u64(),
                target_collection.as_str(),
                &crate::control::crs_context::crs_context_for(state),
            )?;
        }
    }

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

/// Ship the source rows and dispatch the shared Data-Plane RESOLVE pass for
/// one staged merge, decoding all three resolved arms. Never re-derives the
/// classification locally — `collect_merge_plan` is the single shared
/// classifier for both this path and autocommit `run_merge`.
async fn resolve_merge_arms(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    task: &PhysicalTask,
) -> crate::Result<ResolvedMergeArms> {
    let PhysicalPlan::Document(DocumentOp::Merge {
        target_collection,
        source,
        source_alias,
        target_join_col,
        source_join_col,
        clauses,
        rls_write_check,
        declared_primary_key,
        target_system_time,
        ..
    }) = &task.plan
    else {
        // Callers only pass a `Merge` task; a mismatch is a programmer error.
        return Err(crate::Error::PlanError {
            detail: "resolve_merge_arms: resolve on non-MERGE task".into(),
        });
    };

    // Phase 0: read the source relation like a SELECT and ship the rows into
    // the plan; threading `txn_id` folds the source's own staging overlay
    // too.
    let source_rows = read_source_rows(
        &SourceReadContext {
            state,
            identity,
            tenant_id,
            database_id: task.database_id,
            txn_id: task.txn_id,
        },
        source,
    )
    .await?;

    // Phase 1: dispatch the read-only RESOLVE pass against the target's core.
    let resolve_plan =
        PhysicalPlan::Document(DocumentOp::ResolveWrite(Box::new(DocumentOp::Merge {
            target_collection: target_collection.clone(),
            source: source.clone(),
            source_alias: source_alias.clone(),
            target_join_col: target_join_col.clone(),
            source_join_col: source_join_col.clone(),
            clauses: clauses.clone(),
            returning: None,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: Some(source_rows),
            // Read-only classification pass: writes nothing, so no gate applies.
            rls_filters: Vec::new(),
            // The statement's injected write predicate, unread here.
            rls_write_check: rls_write_check.clone(),
            // Writes nothing, so folds no sum delta; the emitted point ops
            // carry their own resolution.
            resolved_sum_targets: Vec::new(),
            declared_primary_key: declared_primary_key.clone(),
            // The block's snapshot: the target rows match at it with the
            // transaction's staged writes merged on top.
            target_system_time: *target_system_time,
        })));
    // Passing `txn_id` lets the RESOLVE pass fold TARGET's staging overlay,
    // so a MERGE reuses a prior statement's row instead of duplicating it.
    let resolve_resp = dispatch_local(
        state,
        tenant_id,
        task.database_id,
        target_collection.as_str(),
        resolve_plan,
        task.txn_id,
    )
    .await?;
    // A refused resolve keeps its Data-Plane code.
    let payload =
        crate::control::server::shared::response_payload::payload_or_typed_error(resolve_resp)?;
    decode_resolve(&payload)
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
                    // Already decided against the merge's write predicate by
                    // `admit_compiled_write_image` above; this op removes that
                    // same row, so re-checking re-runs the same test.
                    rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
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
