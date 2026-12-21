// SPDX-License-Identifier: BUSL-1.1

//! The vShards this node leads, with the Raft group and term of each.
//!
//! Each Raft group's leader counts its vShards' stored bytes, so the cluster
//! sums each vShard once. Every replica stores the same bytes. Counting on the
//! leader alone keeps replicas out of the total.

use std::collections::HashMap;

use nodedb_cluster::RoutingTable;

use crate::control::gateway::live_leaders::LiveLeaders;
use crate::control::state::SharedState;
use crate::types::VShardId;

/// The group a node with no cluster routing files every vShard under. Such a
/// node has no peers, so no other report names this group.
pub const LOCAL_GROUP: LedGroup = LedGroup {
    group_id: 0,
    term: 0,
};

/// A Raft group this node leads, at the term it leads in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LedGroup {
    pub group_id: u64,
    /// The leader term. `0` when the leader source carries no term.
    pub term: u64,
}

/// The vShards this node leads, and the group of each.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LedSet {
    /// The led vShards, in ascending order.
    pub vshards: Vec<u32>,
    group_of: HashMap<u32, LedGroup>,
}

impl LedSet {
    /// The group of led vShard `vshard`, `None` when this node does not lead it.
    pub fn group_of(&self, vshard: u32) -> Option<LedGroup> {
        self.group_of.get(&vshard).copied()
    }

    /// Every led group, in ascending group order, without repeats.
    pub fn groups(&self) -> Vec<LedGroup> {
        let mut groups: Vec<LedGroup> = self.group_of.values().copied().collect();
        groups.sort_unstable_by_key(|group| group.group_id);
        groups.dedup();
        groups
    }

    fn insert(&mut self, vshard: u32, group: LedGroup) {
        self.vshards.push(vshard);
        self.group_of.insert(vshard, group);
    }
}

/// The vShards whose Raft group this node leads. A node with no cluster
/// routing leads every vShard, under [`LOCAL_GROUP`].
///
/// The live Raft snapshot is taken before the routing guard. See
/// [`LiveLeaders`] for the lock order.
pub fn led_vshards(state: &SharedState) -> LedSet {
    let Some(routing_lock) = state.cluster_routing.as_ref() else {
        let mut led = LedSet::default();
        for vshard in 0..VShardId::COUNT {
            led.insert(vshard, LOCAL_GROUP);
        }
        return led;
    };
    let live = LiveLeaders::snapshot(state);
    let routing = routing_lock.read().unwrap_or_else(|p| p.into_inner());
    led_by(&routing, state.node_id, &live)
}

/// The vShards of `routing` whose group `node_id` leads.
///
/// The group's live leader and its live term decide. The routing-table hint
/// and its term decide only when no Raft status source is wired. A group with
/// no known leader is led by no node, so no node counts it until an election
/// ends.
fn led_by(routing: &RoutingTable, node_id: u64, live: &LiveLeaders) -> LedSet {
    let mut leads: HashMap<u64, Option<LedGroup>> = HashMap::new();
    let mut led = LedSet::default();
    for vshard in 0..VShardId::COUNT {
        let Ok(group_id) = routing.group_for_vshard(vshard) else {
            continue;
        };
        let group = *leads.entry(group_id).or_insert_with(|| {
            let (leader, term) = if live.is_wired() {
                (live.leader_of(group_id), live.term_of(group_id))
            } else {
                routing
                    .group_info(group_id)
                    .map_or((0, 0), |info| (info.leader, info.leader_term))
            };
            (leader != 0 && leader == node_id).then_some(LedGroup { group_id, term })
        });
        if let Some(group) = group {
            led.insert(vshard, group);
        }
    }
    led
}

#[cfg(test)]
#[path = "led_vshards_tests.rs"]
mod tests;
