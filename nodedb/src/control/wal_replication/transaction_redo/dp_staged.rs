// SPDX-License-Identifier: BUSL-1.1

//! Merge Data-Plane staged write markers with buffered Control-Plane plans
//! when assembling a committed transaction's redo metadata and config pins.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{
    PhysicalPlan, PinnedWrite, pin_required_collections, written_collections,
};
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::control::planner::calvin::incarnation_names::{NamedIncarnation, incarnation_names};
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::server::shared::write_admission::plan_adds_storage;

/// Combined collections, incarnation names, required pins, and storage-growth
/// flag across buffered plans and DP-staged markers.
pub(super) struct MergedCommitMeta {
    pub collections: Vec<String>,
    pub incarnation_names: Vec<NamedIncarnation>,
    pub required: Vec<String>,
    pub dp_sum_targets: Vec<String>,
    pub adds_storage: bool,
}

/// Merge `plans` and `dp_staged` metadata for `database_id`.
pub(super) fn merge_dp_staged(
    database_id: DatabaseId,
    plans: &[PhysicalPlan],
    dp_staged: &[DpStagedMarker],
) -> crate::Result<MergedCommitMeta> {
    let mut collections: BTreeSet<String> = written_collections(plans).into_iter().collect();
    collections.extend(dp_staged.iter().map(|m| m.collection.as_str().to_owned()));

    let mut incarnation_set: BTreeSet<NamedIncarnation> = incarnation_names(plans, |plan| {
        written_collections(std::slice::from_ref(plan))
    })
    .into_iter()
    .collect();
    incarnation_set.extend(
        dp_staged
            .iter()
            .map(|m| (m.collection.as_str().to_owned(), m.incarnation_kind)),
    );

    let dp_sum_targets = dp_staged
        .iter()
        .flat_map(|m| &m.sum_targets)
        .map(|target| {
            QualifiedCollection::from_request(database_id, target).map(|q| q.as_str().to_owned())
        })
        .collect::<Result<Vec<String>, _>>()?;

    let mut required = pin_required_collections(plans);
    if PinnedWrite::SumTarget.requires_pin() {
        required.extend(dp_sum_targets.iter().cloned());
    }

    Ok(MergedCommitMeta {
        collections: collections.into_iter().collect(),
        incarnation_names: incarnation_set.into_iter().collect(),
        required,
        dp_sum_targets,
        adds_storage: plans.iter().any(plan_adds_storage)
            || dp_staged.iter().any(|m| m.adds_storage),
    })
}

#[cfg(test)]
#[path = "dp_staged_tests.rs"]
mod tests;
