// SPDX-License-Identifier: BUSL-1.1

//! The vShards whose data this node holds as a replica.
//!
//! A vShard is resident here while its data group:
//! - is mounted here: its replica applies the group's log;
//! - lists this node as a voter or a learner;
//! - names this node in its placement: a replica of it is entering here.
//!
//! A vShard outside all three left this node. Its new owners serve it, so
//! the copy here is stale.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use nodedb_cluster::RoutingTable;

/// The vShards resident on `node_id`, and the data group of every vShard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResidencyView {
    pub resident: BTreeSet<u32>,
    /// The data group each vShard routes to.
    pub group_of: BTreeMap<u32, u64>,
}

impl ResidencyView {
    /// The residency of `node_id`, which mounts the groups `mounted`, under
    /// `routing`.
    pub fn of(node_id: u64, mounted: &HashSet<u64>, routing: &RoutingTable) -> Self {
        let mut groups: BTreeSet<u64> = mounted.iter().copied().collect();
        for (group_id, info) in routing.group_members() {
            let placed = info
                .placement
                .as_ref()
                .is_some_and(|placement| placement.contains(&node_id));
            if placed || info.members.contains(&node_id) || info.learners.contains(&node_id) {
                groups.insert(*group_id);
            }
        }
        let resident = groups
            .iter()
            .flat_map(|group_id| routing.vshards_for_group(*group_id))
            .collect();
        let group_of = routing
            .vshard_to_group()
            .iter()
            .enumerate()
            .filter_map(|(vshard, group)| u32::try_from(vshard).ok().map(|v| (v, *group)))
            .collect();
        Self { resident, group_of }
    }

    /// Whether `vshard_id` is resident here.
    pub fn holds(&self, vshard_id: u32) -> bool {
        self.resident.contains(&vshard_id)
    }

    /// The data groups of `vshards`.
    pub fn groups_of(&self, vshards: &[u32]) -> BTreeSet<u64> {
        vshards
            .iter()
            .filter_map(|vshard| self.group_of.get(vshard).copied())
            .collect()
    }
}

#[cfg(test)]
#[path = "resident_tests.rs"]
mod tests;
