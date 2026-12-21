// SPDX-License-Identifier: BUSL-1.1

//! Refusal of an array read under a redaction policy.
//!
//! Column redaction does not cover array attributes. A slice predicate, a
//! polygon zone, a reducer, a group dim, and an elementwise op each consume
//! stored cells on the Data Plane, and the plan names no attribute this pass
//! can check by name. A policy can still name an array: one written before the
//! array existed, or one that races its creation. So a read of such an array
//! is refused whole.

use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{ArrayOp, ClusterArrayOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use super::super::lookup::RefusalCtx;

/// Refuse `plan` when it reads an array one of the requester's roles has a
/// redaction rule on.
pub(super) fn refuse_array_reads(plan: &PhysicalPlan, ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    for array in read_arrays(plan) {
        let qualified = QualifiedCollection::new(array.database_id, &array.name);
        if ctx.collection_is_redacted(qualified.as_str()) {
            return Err(ctx.refusal(format!(
                "array '{}' is named by a redaction policy for this role: reading it is not \
                 permitted, because column redaction does not cover array attributes",
                array.name
            )));
        }
    }
    Ok(())
}

/// The arrays `plan` itself reads stored cells of. Exhaustive over
/// [`PhysicalPlan`], [`ArrayOp`], and [`ClusterArrayOp`].
fn read_arrays(plan: &PhysicalPlan) -> Vec<&ArrayId> {
    match plan {
        PhysicalPlan::Array(op) => match op {
            ArrayOp::Slice { array_id, .. }
            | ArrayOp::Aggregate { array_id, .. }
            | ArrayOp::SurrogateBitmapScan { array_id, .. } => vec![array_id],
            ArrayOp::Elementwise { left, right, .. } => vec![left, right],
            ArrayOp::OpenArray { .. }
            | ArrayOp::Put { .. }
            | ArrayOp::Delete { .. }
            | ArrayOp::Flush { .. }
            | ArrayOp::Compact { .. }
            | ArrayOp::DropArray { .. }
            | ArrayOp::RekeyArray { .. }
            | ArrayOp::PurgeArrayDrop { .. } => Vec::new(),
        },
        PhysicalPlan::ClusterArray(op) => match op {
            ClusterArrayOp::Slice { array_id, .. } | ClusterArrayOp::Agg { array_id, .. } => {
                vec![array_id]
            }
            ClusterArrayOp::Elementwise { left, right, .. } => vec![left, right],
            ClusterArrayOp::Put { .. }
            | ClusterArrayOp::Delete { .. }
            | ClusterArrayOp::Flush { .. }
            | ClusterArrayOp::Compact { .. } => Vec::new(),
        },
        PhysicalPlan::Document(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::ClusterEvent(_) => Vec::new(),
    }
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
