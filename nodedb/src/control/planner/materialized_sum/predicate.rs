// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane resolution of materialized-sum targets for
//! PREDICATE-driven writes (`BulkUpdate`, `BulkDelete`, `TRUNCATE`): no body
//! to read a join key off at plan time, so this resolves from a recon scan
//! of the same predicate instead, like the OLLP dependent-predicate path.
//!
//! [`super::resolve::source_drives_bindings`] gates the scan BEFORE it
//! runs, since nearly every collection drives no binding. The Data-Plane
//! leader then re-verifies the join-key set against the rows it actually
//! matched, returning `OllpRetryRequired` before writing on any drift — a
//! silent divergence will leave a stored total that disagrees with
//! `SUM(...)` over the source rows.

use std::sync::Arc;

use nodedb_physical::physical_plan::{
    DocumentOp, MaterializedSumBinding, ResolvedSumTarget, UpdateValue,
};
use nodedb_types::id::TxnId;

use super::coerce::SourceCoercer;
use super::recon::{read_cut, recon_scan_row_values};
use super::resolve::{lookup_join_value, source_drives_bindings};
use super::resolve_target::ResolvedTargets;
use super::settle::{
    SettleInput, Settlement, co_resident_target_keys, omit_shipped, settle_cross_shard_images,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

/// What a predicate-driven statement does to each row it matches.
enum PredicateEffect {
    /// The rows are rewritten by the statement's assignments.
    Assign,
    /// The rows are removed.
    Remove,
}

/// Everything the recon scan and the fold need from a predicate-driven plan.
struct PredicateScope {
    /// Source collection as it appears on the plan (db-qualified).
    collection: String,
    /// Serialized `Vec<ScanFilter>`; empty means "every row".
    filters: Vec<u8>,
    /// The statement's `SET` assignments, so an update that rewrites a join
    /// column resolves the target it moves rows ONTO as well as the one it
    /// moves them off. Empty for the delete-shaped plans.
    updates: Vec<(String, UpdateValue)>,
    /// What the statement does to each matched row, which decides the
    /// post-image a cross-shard delta is folded against.
    effect: PredicateEffect,
}

/// Resolve `op`'s materialized-sum targets, and settle its cross-shard
/// balances, when it is a predicate-driven write.
///
/// Returns `Ok(Some(..))` when `op` is one of those plans — whether or not its
/// collection drives a binding — so the caller knows the op is accounted for and
/// does not also run the body-driven pass over it. `Ok(None)` means `op` is not
/// predicate-driven and the caller still owns it.
///
/// `txn_id` is the source task's own transaction, which each shipped balance
/// task inherits. `read_txn` is the open transaction the statement runs in:
/// the recon scan reads through its staging overlay, as the staged write
/// itself matches rows.
pub(super) async fn resolve_predicate_sum_targets(
    state: &SharedState,
    op: &mut DocumentOp,
    txn_id: Option<TxnId>,
    read_txn: Option<TxnId>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<Option<Settlement>> {
    let Some(scope) = predicate_scope(op) else {
        return Ok(None);
    };
    // The gate, before any scan: a collection driving nothing pays nothing.
    let Some(bindings) = source_drives_bindings(state, &scope.collection, tenant_id, database_id)?
    else {
        return Ok(Some(Settlement::empty()));
    };

    // The cut the scan's images are validated at, taken before the scan.
    let observed_at = read_cut(state).await?;
    let rows = recon_scan_row_values(
        state,
        tenant_id,
        database_id,
        read_txn,
        &scope.collection,
        // Cloned rather than moved: `scope` is still needed below to fold the
        // images from this same scan, and a filter blob is negligible beside the
        // scan it drives.
        scope.filters.clone(),
    )
    .await?;
    // Folded from the SAME scan the resolution came from: a second scan will
    // see a different snapshot, and two snapshots is two totals. Each
    // post-image passes the source collection's declared-type coercion first
    // so both target resolution and settled deltas match the stored rows.
    let crs = crate::control::crs_context::crs_context_for(state);
    let coercer = SourceCoercer::for_collection(state, tenant_id, database_id, &scope.collection)?;
    let images = predicate_images(&scope, &rows, &coercer, &crs)?;
    let mut resolved =
        resolve_scanned_images(state, &bindings, &images, tenant_id, database_id, trace_id).await?;
    let input = SettleInput {
        source_collection: &scope.collection,
        images: &images,
        // A predicate names its rows by content, not by identity, so the
        // observation this settlement rests on is the whole collection: a row
        // that JOINS the match set after the scan has to invalidate it too.
        source_row: None,
        observed_at,
        crs: &crs,
    };
    let settlement =
        settle_cross_shard_images(&bindings, &input, &resolved, txn_id, tenant_id, database_id)?;
    omit_shipped(
        &mut resolved,
        &settlement.shipped,
        &co_resident_target_keys(&bindings, &input, database_id)?,
    );
    set_predicate_resolution(op, resolved);
    Ok(Some(settlement))
}

/// The pre-/post-image pair each matched row produces, with each post-image
/// coerced to the source collection's declared column types.
fn predicate_images(
    scope: &PredicateScope,
    rows: &[nodedb_types::Value],
    coercer: &SourceCoercer,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<(Option<nodedb_types::Value>, Option<nodedb_types::Value>)>> {
    let mut images = Vec::with_capacity(rows.len());
    for row in rows {
        images.push(match scope.effect {
            PredicateEffect::Remove => (Some(row.clone()), None),
            PredicateEffect::Assign => {
                let mut post =
                    crate::query::apply_update_assignments_value(row, &scope.updates, crs)?;
                coercer.coerce_row(&mut post, crs)?;
                (Some(row.clone()), Some(post))
            }
        });
    }
    Ok(images)
}

/// Resolve every join value the scanned pre-/post-images need into its target
/// row's surrogate.
///
/// One entry per DISTINCT `(target collection, join value)` PAIR, mirroring the
/// body-driven resolution: a predicate matching many rows against one target
/// resolves that target once, and two bindings that share a join column but
/// name different targets each get their own entry.
async fn resolve_scanned_images(
    state: &SharedState,
    bindings: &Arc<Vec<MaterializedSumBinding>>,
    images: &[(Option<nodedb_types::Value>, Option<nodedb_types::Value>)],
    tenant_id: TenantId,
    database_id: DatabaseId,
    trace_id: TraceId,
) -> crate::Result<Vec<ResolvedSumTarget>> {
    let mut rows = Vec::with_capacity(images.len() * 2);
    for (old, new) in images {
        rows.extend(old.iter().cloned());
        rows.extend(new.iter().cloned());
    }
    let mut resolved = ResolvedTargets::new();
    let crs = crate::control::crs_context::crs_context_for(state);
    for binding in bindings.iter() {
        let join_values = crate::query::binding_join_keys_value(binding, &[], &rows, &crs)?;
        for join_value in join_values {
            resolved
                .resolve(&binding.target_collection, join_value, async |v| {
                    lookup_join_value(state, binding, v, tenant_id, database_id, trace_id)
                        .await
                        .map(Some)
                })
                .await?;
        }
    }
    Ok(resolved.into_vec())
}

/// The scan inputs of a predicate-driven write, or `None` for every other op.
///
/// Exhaustive so a new `DocumentOp` variant must state whether it names its rows
/// by predicate. `UpdateFromJoin` is deliberately absent: which target rows it
/// matches depends on the SOURCE collection's rows, which are only shipped by
/// its Control-Plane orchestrator — so it resolves there, from the RESOLVE
/// pass's own classification, rather than from a predicate-only scan that will
/// over-approximate the match set.
fn predicate_scope(op: &DocumentOp) -> Option<PredicateScope> {
    match op {
        DocumentOp::BulkUpdate {
            collection,
            filters,
            updates,
            ..
        } => Some(PredicateScope {
            collection: collection.to_string(),
            filters: filters.clone(),
            updates: updates.clone(),
            effect: PredicateEffect::Assign,
        }),
        DocumentOp::BulkDelete {
            collection,
            filters,
            ..
        } => Some(PredicateScope {
            collection: collection.to_string(),
            filters: filters.clone(),
            updates: Vec::new(),
            effect: PredicateEffect::Remove,
        }),
        // TRUNCATE removes every row, so it carries no filter — the empty
        // filter set is exactly "every row" to the recon scan.
        DocumentOp::Truncate { collection, .. } => Some(PredicateScope {
            collection: collection.to_string(),
            filters: Vec::new(),
            updates: Vec::new(),
            effect: PredicateEffect::Remove,
        }),
        DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointPut { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        // Carries decided rows, not a predicate: its resolution was settled on
        // the plan the resolve pass read.
        | DocumentOp::ResolvedWrite { .. }
        // A derived balance write names its target row directly; it is not a
        // predicate-driven statement and drives no binding of its own.
        | DocumentOp::ApplyBalanceDelta { .. } => None,
    }
}

/// Write the resolution into the op's slot. Exhaustive for the same reason
/// [`predicate_scope`] is.
fn set_predicate_resolution(op: &mut DocumentOp, resolved: Vec<ResolvedSumTarget>) {
    match op {
        DocumentOp::BulkUpdate {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BulkDelete {
            resolved_sum_targets,
            ..
        }
        | DocumentOp::Truncate {
            resolved_sum_targets,
            ..
        } => *resolved_sum_targets = resolved,
        DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointPut { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => {}
    }
}
