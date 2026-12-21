// SPDX-License-Identifier: BUSL-1.1

//! The collection whose vShard a plan runs on.

use nodedb_physical::physical_plan::{CrdtOp, MetaOp, PhysicalPlan};

use super::version_set::touched_collections;

/// The database-qualified collection whose vShard `plan` runs on. `None` for
/// a plan that names no collection.
///
/// The first collection the plan touches homes it. Two plans add no entry to
/// the version set, yet run on one collection's vShard:
///
/// - A constraint install or removal: its entry rides that collection's
///   data Raft log.
/// - A `REFRESH CONTINUOUS AGGREGATE` wait: the cut it waits for applies on
///   the replicas of its root source's group.
///
/// The gateway router and the node that executes a forwarded plan both home
/// a plan here, so they agree on its vShard.
pub fn home_collection(plan: &PhysicalPlan) -> Option<String> {
    if let PhysicalPlan::Crdt(
        CrdtOp::SetConstraints { collection, .. } | CrdtOp::DropConstraints { collection, .. },
    )
    | PhysicalPlan::Meta(MetaOp::AwaitContinuousAggregateRefresh { collection, .. }) = plan
    {
        return Some(collection.as_str().to_owned());
    }
    touched_collections(plan).into_iter().next()
}

#[cfg(test)]
#[path = "home_collection_tests.rs"]
mod tests;
