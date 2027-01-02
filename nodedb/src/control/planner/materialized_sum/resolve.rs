// SPDX-License-Identifier: BUSL-1.1

//! The Control-Plane pass that resolves each planned write's materialized-sum
//! target rows and writes them onto the plan.

use std::sync::Arc;

use nodedb_physical::physical_plan::{
    DocumentOp, MaterializedSumBinding, PhysicalPlan, ResolvedSumTarget,
};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::Surrogate;

use super::coerce::SourceCoercer;
use super::resolve_target::ResolvedTargets;
use super::settle::{
    SettleInput, co_resident_target_keys, omit_shipped, settle_cross_shard_images,
};
use super::stored::stored_row_scopes;
use crate::control::server::shared::session::read_set::ReadSetEntry;
use crate::control::server::surrogate_exchange::lookup_surrogate_routed;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId, TxnId};

/// Resolve the materialized-sum target rows for every document write in
/// `tasks`, storing the result in that op's `resolved_sum_targets`.
///
/// Three join-value sources feed resolution, and one op can draw on more
/// than one: row BODIES read straight off each op; the PREDICATE
/// `BulkUpdate`/`BulkDelete`/`TRUNCATE` name rows by (via a recon scan);
/// and the STORED row a point write rewrites/removes (`PointDelete`/
/// `PointUpdate` have no other source; `PointPut`/`Upsert` need it for a
/// join-key rewrite's abandoned target). `UpdateFromJoin`/`InsertSelect`/
/// `Merge` are resolved by their own orchestrators instead. A collection
/// driving no binding costs one cached index probe and nothing else.
///
/// Also appends [`ApplyBalanceDelta`] tasks: a binding whose TARGET is
/// cross-shard can't apply inside the source write's transaction, so this
/// pass folds the read images and appends one task per settled balance,
/// homed on the target (deferral recorded by removing the join value from
/// the source op's resolution — see [`super::settle`]).
///
/// The returned [`ReadSetEntry`]s cover the folded images, each at the cut
/// its read took; the caller must union them into the dispatch read-set so
/// the apply aborts the statement on concurrent source writes, before any
/// row moves.
///
/// `read_txn` is the open transaction the statement runs in, `None` outside a
/// transaction block. Every source read goes through its staging overlay, so
/// each image is the row as this transaction sees it. A planned task's own
/// `txn_id` does not say this: the planner leaves it unset, and the staging
/// gate stamps it only after this pass.
pub async fn resolve_materialized_sum_targets(
    state: &SharedState,
    tasks: &mut Vec<PhysicalTask>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    read_txn: Option<TxnId>,
    trace_id: TraceId,
) -> crate::Result<Vec<ReadSetEntry>> {
    let schema_version = state.schema_version.current();
    let catalog = state.credentials.catalog();
    let mut appended: Vec<PhysicalTask> = Vec::new();
    let mut reads: Vec<ReadSetEntry> = Vec::new();

    for task in tasks.iter_mut() {
        let txn_id = task.txn_id;
        let PhysicalPlan::Document(op) = &mut task.plan else {
            continue;
        };
        // Predicate-driven plans resolve from their own recon scan and settle
        // their own cross-shard balances; the body-driven path below never sees
        // them.
        if let Some(settlement) = super::predicate::resolve_predicate_sum_targets(
            state,
            op,
            txn_id,
            read_txn,
            tenant_id,
            database_id,
            trace_id,
        )
        .await?
        {
            appended.extend(settlement.tasks);
            reads.extend(settlement.reads);
            continue;
        }
        // The read of `op` is scoped so the borrows the two classifications hold
        // end before the resolution is written back through `&mut op`.
        let outcome = {
            let carried = value_carrying(op);
            let stored = stored_row_scopes(op, read_txn);
            // The two classifications name the same collection when both apply;
            // an op that is neither carries no join value at all and is skipped.
            let Some(collection) = stored
                .first()
                .map(|scope| scope.collection)
                .or_else(|| carried.as_ref().map(|(collection, _)| *collection))
            else {
                continue;
            };

            // The gate, before any read: a collection driving nothing pays one
            // cached index probe and nothing else.
            let source =
                nodedb_types::CollectionKey::from_qualified_str(database_id, collection)?.name();
            let Some(bindings) = state.materialized_sum_index.bindings_for_source(
                catalog,
                schema_version,
                database_id,
                tenant_id,
                source,
            )?
            else {
                continue;
            };

            let coercer = SourceCoercer::for_collection(state, tenant_id, database_id, collection)?;
            let mut resolved = match &carried {
                Some((_, bodies)) => {
                    resolve_bodies(
                        state,
                        &bindings,
                        bodies,
                        &coercer,
                        tenant_id,
                        database_id,
                        trace_id,
                    )
                    .await?
                }
                None => ResolvedTargets::new(),
            };
            // A point write that rewrites a stored row reads it here — for the
            // join values it addresses AND for the pre-image a cross-shard
            // delta is folded from. One read, one snapshot: settling from a
            // second read will total a different one.
            if stored.is_empty() {
                (resolved.into_vec(), Vec::new())
            } else {
                let source = super::stored::SumSource {
                    state,
                    bindings: &bindings,
                    coercer: &coercer,
                    tenant_id,
                    database_id,
                    trace_id,
                };
                let mut images = Vec::with_capacity(stored.len());
                for scope in &stored {
                    images.push(
                        super::stored::extend_with_stored_row(&source, scope, &mut resolved)
                            .await?,
                    );
                }
                let mut resolved = resolved.into_vec();
                let crs = crate::control::crs_context::crs_context_for(state);
                // Every row settles against the whole resolution, before any
                // shipped value leaves it.
                let mut settlements = Vec::with_capacity(stored.len());
                let mut shipped = Vec::new();
                let mut still_needed = Vec::new();
                for (scope, images) in stored.iter().zip(&images) {
                    let input = SettleInput {
                        source_collection: collection,
                        images: &images.images,
                        source_row: Some(scope.surrogate),
                        observed_at: images.observed_at,
                        crs: &crs,
                    };
                    let mut settlement = settle_cross_shard_images(
                        &bindings,
                        &input,
                        &resolved,
                        txn_id,
                        tenant_id,
                        database_id,
                    )?;
                    shipped.append(&mut settlement.shipped);
                    still_needed.extend(co_resident_target_keys(&bindings, &input, database_id)?);
                    settlements.push(settlement);
                }
                // The resolution the source op keeps is the one the source
                // core can still apply. Removing the shipped values IS the
                // deferral: what is left resolved is exactly what no sibling
                // task carries.
                omit_shipped(&mut resolved, &shipped, &still_needed);
                (resolved, settlements)
            }
        };
        let (resolved, settlements) = outcome;
        set_resolved(op, resolved);
        for settlement in settlements {
            appended.extend(settlement.tasks);
            reads.extend(settlement.reads);
        }
    }

    // Every protocol settles here, so one refusal covers each of them.
    crate::control::planner::calvin::refuse_repeated_settled_rows(&reads)?;
    tasks.extend(appended);
    Ok(reads)
}

/// The `(collection, bodies)` of a write op that carries row bodies, or `None`
/// for every op that does not. The match is exhaustive so a new `DocumentOp`
/// variant must state which side it is on.
fn value_carrying(op: &DocumentOp) -> Option<(&str, Vec<&[u8]>)> {
    match op {
        DocumentOp::PointInsert {
            collection, value, ..
        }
        | DocumentOp::PointPut {
            collection, value, ..
        }
        | DocumentOp::Upsert {
            collection, value, ..
        } => Some((collection.as_str(), vec![value.as_slice()])),
        DocumentOp::BatchInsert {
            collection,
            documents,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            documents,
            ..
        } => Some((
            collection.as_str(),
            documents.iter().map(|(_, v)| v.as_slice()).collect(),
        )),
        // No row body at plan time: a delete names a row it does not carry, and
        // an update carries field assignments rather than a whole row. Their
        // join values come off the STORED row instead — see
        // [`stored_row_scopes`].
        DocumentOp::PointDelete { .. } | DocumentOp::PointUpdate { .. } => None,
        // Predicate-driven and read-only ops.
        DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::MaterializeScan { .. }
        // Already resolved: the resolve pass copied the intercepted plan's own
        // resolution onto every mutation it produced.
        | DocumentOp::ResolvedWrite { .. }
        // Already resolved: this op IS the resolution, carrying the target
        // row's surrogate the Control Plane looked up when it appended it.
        | DocumentOp::ApplyBalanceDelta { .. } => None,
    }
}

/// Write the resolution into the op's slot. Exhaustive for the same reason
/// [`value_carrying`] is.
fn set_resolved(op: &mut DocumentOp, resolved: Vec<ResolvedSumTarget>) {
    match op {
        DocumentOp::PointInsert {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::PointPut {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::Upsert {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BatchInsert {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BatchUpsert {
            resolved_sum_targets,
            ..
        }
        // Resolved from the STORED row rather than from a carried body, but the
        // slot they travel in is the same one.
        | DocumentOp::PointDelete {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::PointUpdate {
            resolved_sum_targets,
            ..
        } => *resolved_sum_targets = resolved,
        DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => {}
    }
}

/// Resolve the materialized-sum targets for a set of row BODIES of one source
/// collection, for a caller that holds the bodies itself rather than a plan.
///
/// This is the seam the autocommit Control-Plane orchestrators use.
/// `INSERT ... SELECT`, `MERGE` and `UPDATE ... FROM` resolve their rows on the
/// Control Plane and re-issue concrete work (a `BatchInsert` page, an APPLY
/// pass, a write pass) that never passes through
/// [`resolve_materialized_sum_targets`]. Without this they will ship an empty
/// resolution and the Data-Plane fold will have no target to address. Every
/// binding they resolve is co-resident: a statement that moves a cross-shard
/// sum runs in an implicit transaction on every protocol and never reaches
/// them
/// ([`statement_needs_implicit_txn`](crate::control::server::shared::txn_route::statement_needs_implicit_txn)).
///
/// `source_collection` is the db-qualified name as it appears on the plan.
/// Returns an empty vec — and issues no lookup at all — when the collection
/// drives no binding.
pub async fn resolve_sum_targets_for_bodies(
    state: &SharedState,
    bodies: &[&[u8]],
    source_collection: &str,
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<Vec<ResolvedSumTarget>> {
    let schema_version = state.schema_version.current();
    let catalog = state.credentials.catalog();
    let source =
        nodedb_types::CollectionKey::from_qualified_str(database_id, source_collection)?.name();
    let Some(bindings) = state.materialized_sum_index.bindings_for_source(
        catalog,
        schema_version,
        database_id,
        tenant_id,
        source,
    )?
    else {
        return Ok(Vec::new());
    };
    let coercer = SourceCoercer::for_collection(state, tenant_id, database_id, source_collection)?;
    Ok(resolve_bodies(
        state,
        &bindings,
        bodies,
        &coercer,
        tenant_id,
        database_id,
        trace_id,
    )
    .await?
    .into_vec())
}

/// Whether `source_collection` drives any materialized-sum binding.
///
/// The gate every predicate-driven resolver checks FIRST: a collection that
/// drives nothing must not pay for a recon scan, which is the whole cost of the
/// predicate path. `source_collection` is the db-qualified plan name.
pub fn source_drives_bindings(
    state: &SharedState,
    source_collection: &str,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<Option<Arc<Vec<MaterializedSumBinding>>>> {
    let schema_version = state.schema_version.current();
    let catalog = state.credentials.catalog();
    let source =
        nodedb_types::CollectionKey::from_qualified_str(database_id, source_collection)?.name();
    state.materialized_sum_index.bindings_for_source(
        catalog,
        schema_version,
        database_id,
        tenant_id,
        source,
    )
}

/// Whether `source_collection` drives a materialized sum whose target does not
/// share its vShard. `source_collection` is the db-qualified plan name.
///
/// Such a balance cannot ride a write applied on the source's vShard alone.
/// It ships on an `ApplyBalanceDelta` task homed on the target, so the write
/// that moves it must run where Calvin can commit the pair together.
pub fn drives_cross_shard_sum(
    state: &SharedState,
    source_collection: &str,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<bool> {
    let Some(bindings) = source_drives_bindings(state, source_collection, tenant_id, database_id)?
    else {
        return Ok(false);
    };
    let source = nodedb_types::CollectionKey::from_qualified_str(database_id, source_collection)?;
    Ok(bindings.iter().any(|binding| {
        !crate::query::sum_target_is_co_resident(source, &binding.target_collection)
    }))
}

/// Resolve one already-extracted join VALUE to its target row's surrogate.
///
/// `lookup_surrogate_routed`, never `assign_surrogate_routed`: a join value that
/// names no existing target row must fail the statement, not mint identity for a
/// row that does not exist.
pub(super) async fn lookup_join_value(
    state: &SharedState,
    binding: &MaterializedSumBinding,
    join_value: &str,
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<Surrogate> {
    lookup_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &binding.target_collection),
        tenant_id,
        join_value.as_bytes(),
        trace_id,
    )
    .await?
    .ok_or_else(|| crate::Error::MaterializedSumTargetNotFound {
        target_collection: binding.target_collection.clone(),
        join_column: binding.join_column.clone(),
        join_value: join_value.to_string(),
    })
}

/// Resolve every `(binding, body)` pair to its target row's surrogate.
///
/// One entry per DISTINCT `(target collection, join value)` PAIR: a batch that
/// touches the same target row many times resolves it once, while two bindings
/// that share a join column and name different targets each get their own entry
/// — deduping on the value alone will resolve the first and silently hand its
/// target row to the second.
async fn resolve_bodies(
    state: &SharedState,
    bindings: &Arc<Vec<MaterializedSumBinding>>,
    bodies: &[&[u8]],
    coercer: &SourceCoercer,
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<ResolvedTargets> {
    let crs = crate::control::crs_context::crs_context_for(state);
    let pairs = coercer.body_join_values(bindings, bodies, &crs)?;
    let mut resolved = ResolvedTargets::new();
    for (idx, join_value) in pairs {
        let binding = &bindings[idx];
        resolved
            .resolve(&binding.target_collection, join_value, async |v| {
                lookup_join_value(state, binding, v, tenant_id, database_id, trace_id)
                    .await
                    .map(Some)
            })
            .await?;
    }
    Ok(resolved)
}

#[cfg(test)]
#[path = "resolve_tests.rs"]
mod tests;
