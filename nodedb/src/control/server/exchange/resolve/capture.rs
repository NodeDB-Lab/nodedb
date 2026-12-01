// SPDX-License-Identifier: BUSL-1.1

//! Per-collection read capture for the distributed read resolvers.

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp, TextOp, VectorOp};

use crate::control::server::exchange::full_scan::{ScanSide, read_set_scan_plan};
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::state::SharedState;
use crate::types::ReadShards;

/// One base collection's read observation from a distributed read whose result
/// is materialized on the coordinator.
///
/// Emitted by BOTH the GATHER path (`resolve::exchange` — one capture per base
/// collection under a root `Exchange{Gather}`, including both sides of a
/// gathered `HashJoin`) and the SHUFFLE path (`resolve::shuffle` /
/// `resolve::shuffle_aggregate` — one per join side). Each carries that
/// collection's own bare full-collection scan plan and the vShards the
/// gather/producers read. The record seam re-derives the collection /
/// engine / read key from `scan_plan` (a single-collection scan, so it is NOT
/// collapsed to just the left side the way a `HashJoin` plan is) and records
/// one entry per vShard in `read_vshards`, so commit validates each
/// collection on its own vShard at the snapshot ordinal.
/// This closes the serializability hole where a build-side (or non-left)
/// collection never appeared in the read-set and a concurrent write to it went
/// undetected.
pub struct DistributedReadCapture {
    pub scan_plan: PhysicalPlan,
    pub read_vshards: ReadShards,
}

/// Collection still read directly by `plan` on the Data Plane (i.e. not already
/// materialized into a `ProviderScan` and captured when embedded).
pub(in crate::control::server::exchange::resolve) fn unmaterialized_probe_collection(
    plan: &PhysicalPlan,
) -> Option<String> {
    match plan {
        PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner)) => {
            unmaterialized_probe_collection(inner)
        }
        PhysicalPlan::Query(QueryOp::Exchange(ex)) => unmaterialized_probe_collection(&ex.child),
        PhysicalPlan::Query(
            QueryOp::HashJoin {
                left_collection,
                left_input,
                ..
            }
            | QueryOp::NestedLoopJoin {
                left_collection,
                left_input,
                ..
            }
            | QueryOp::SortMergeJoin {
                left_collection,
                left_input,
                ..
            },
        ) => (left_input.is_none() && !left_collection.as_str().is_empty())
            .then(|| left_collection.to_string()),
        PhysicalPlan::Query(
            QueryOp::LateralTopK {
                inner_collection, ..
            }
            | QueryOp::LateralLoop {
                inner_collection, ..
            },
        ) => (!inner_collection.as_str().is_empty()).then(|| inner_collection.to_string()),
        PhysicalPlan::Query(
            QueryOp::Aggregate { input: Some(_), .. }
            | QueryOp::PartialAggregateState { input: Some(_), .. }
            | QueryOp::ProviderScan { .. },
        ) => None,
        PhysicalPlan::Vector(
            VectorOp::Search { collection, .. }
            | VectorOp::MultiSearch { collection, .. }
            | VectorOp::SparseSearch { collection, .. }
            | VectorOp::MultiVectorScoreSearch { collection, .. },
        )
        | PhysicalPlan::Text(
            TextOp::HybridSearch { collection, .. } | TextOp::HybridSearchTriple { collection, .. },
        ) => (!collection.as_str().is_empty()).then(|| collection.to_string()),
        other => other
            .collection()
            .filter(|c| !c.is_empty())
            .map(str::to_owned),
    }
}

/// Record an in-transaction read capture for `collection` at `read_vshards`.
pub(in crate::control::server::exchange::resolve) fn push_collection_capture(
    state: &SharedState,
    scope: ReadScope<'_>,
    collection: Option<&str>,
    read_vshards: &ReadShards,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<()> {
    let (Some(_), Some(coll)) = (scope.txn_id, collection) else {
        return Ok(());
    };
    if coll.is_empty() {
        return Ok(());
    }
    let scan_plan = read_set_scan_plan(
        state,
        scope.database_id,
        scope.tenant_id,
        ScanSide::read_set_only(coll),
    )?;
    captures.push(DistributedReadCapture {
        scan_plan,
        read_vshards: read_vshards.clone(),
    });
    Ok(())
}
