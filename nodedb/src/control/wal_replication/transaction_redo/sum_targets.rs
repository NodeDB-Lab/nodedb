// SPDX-License-Identifier: BUSL-1.1

//! The materialized-sum resolution a transaction's buffered plans carry,
//! regrouped by source collection for the redo apply.

#![deny(clippy::wildcard_enum_match_arm)]

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, RedoSumTargets, ResolvedSumTarget};

/// Every sum target `plans` fold on the source's own core, one entry per
/// source collection, in collection order. A target resolved by several plans
/// is listed once.
///
/// The install folds every row of a collection against this one merged
/// table. So a target a plan defers onto its own `ApplyBalanceDelta` task
/// never enters it. Otherwise a sibling row of the same collection, a DELETE
/// next to an INSERT on the same account, folds that target on the source's
/// core as well as the shipped task moving it.
pub fn redo_sum_targets(plans: &[PhysicalPlan]) -> Vec<RedoSumTargets> {
    let mut by_collection: BTreeMap<String, RedoSumTargets> = BTreeMap::new();
    extend_redo_sum_targets(&mut by_collection, plans);
    by_collection.into_values().collect()
}

/// Fold `plans`'s sum targets into `by_collection`, one entry per source
/// collection, deduplicating targets within each collection.
pub(crate) fn extend_redo_sum_targets(
    by_collection: &mut BTreeMap<String, RedoSumTargets>,
    plans: &[PhysicalPlan],
) {
    for plan in plans {
        let PhysicalPlan::Document(op) = plan else {
            continue;
        };
        let Some((collection, resolved, deferred)) = document_sum_targets(op) else {
            continue;
        };
        let mut folded = resolved
            .iter()
            .filter(|target| !shipped_on_own_task(target, deferred))
            .peekable();
        if folded.peek().is_none() {
            continue;
        }
        let entry = by_collection
            .entry(collection.to_string())
            .or_insert_with(|| RedoSumTargets {
                collection: collection.to_string(),
                resolved: Vec::new(),
            });
        for target in folded {
            if !entry.resolved.contains(target) {
                entry.resolved.push(target.clone());
            }
        }
    }
}

/// Whether `target` names a target collection its plan defers onto its own
/// `ApplyBalanceDelta` task.
fn shipped_on_own_task(target: &ResolvedSumTarget, deferred: &[String]) -> bool {
    deferred.contains(&target.target_collection)
}

pub(crate) type SumTargetSlots<'a> = (&'a str, &'a [ResolvedSumTarget], &'a [String]);

/// The source collection and sum-target slots of one document write.
pub(crate) fn document_sum_targets(op: &DocumentOp) -> Option<SumTargetSlots<'_>> {
    match op {
        DocumentOp::PointInsert {
            collection,
            resolved_sum_targets,
            deferred_sum_targets,
            ..
        }
        | DocumentOp::BatchInsert {
            collection,
            resolved_sum_targets,
            deferred_sum_targets,
            ..
        } => Some((
            collection.as_str(),
            resolved_sum_targets,
            deferred_sum_targets,
        )),
        DocumentOp::PointPut {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::PointDelete {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::Upsert {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BulkUpdate {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::BulkDelete {
            collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::Truncate {
            collection,
            resolved_sum_targets,
            ..
        } => Some((collection.as_str(), resolved_sum_targets, &[])),
        DocumentOp::UpdateFromJoin {
            target_collection,
            resolved_sum_targets,
            ..
        }
        | DocumentOp::Merge {
            target_collection,
            resolved_sum_targets,
            ..
        } => Some((target_collection.as_str(), resolved_sum_targets, &[])),
        // Reads, index DDL, and the ops that carry no sum resolution of their
        // own: a balance delta IS the target write, and a resolved write
        // carries its resolution per mutation, never staged in a transaction.
        DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ApplyBalanceDelta { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::ResolvedWrite { .. } => None,
    }
}

#[cfg(test)]
#[path = "sum_targets_tests.rs"]
mod tests;
