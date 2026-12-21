// SPDX-License-Identifier: BUSL-1.1

//! Live Raft leadership snapshot for routing decisions.
//!
//! Lock order: take the Raft status first, then the routing guard.
//! `raft_status_fn` locks `MultiRaft`, and `MultiRaft` reads the routing table under that lock.
//! A caller that holds a routing guard while it takes Raft status inverts that order.
//! A queued routing writer then blocks the nested routing read, and the node deadlocks.
//! [`LiveLeaders::snapshot`] holds no routing guard, so callers take it before any guard.

use nodedb_cluster::{GroupStatus, RoutingTable};

use crate::control::state::SharedState;

use super::route::RouteDecision;
use super::router::resolve_decision;

/// Each hosted group's leader as this node's Raft knows it.
///
/// `None` means no Raft status source is wired. Routing then falls back to
/// the routing-table hint alone.
pub struct LiveLeaders {
    statuses: Option<Vec<GroupStatus>>,
}

impl LiveLeaders {
    /// Snapshot live leadership from `state.raft_status_fn`.
    ///
    /// The caller must not hold a `cluster_routing` guard. See the module docs.
    pub fn snapshot(state: &SharedState) -> Self {
        Self {
            statuses: state.raft_status_fn.get().map(|status| status()),
        }
    }

    /// Whether a Raft status source answered this snapshot.
    pub fn is_wired(&self) -> bool {
        self.statuses.is_some()
    }

    /// The live leader of `group_id`, or `0` when Raft knows none.
    pub fn leader_of(&self, group_id: u64) -> u64 {
        self.statuses
            .as_deref()
            .and_then(|statuses| statuses.iter().find(|s| s.group_id == group_id))
            .map_or(0, |s| s.leader_id)
    }

    /// This node's Raft term of `group_id`, or `0` when Raft knows no such
    /// group here. A leader's term is the term it leads in.
    pub fn term_of(&self, group_id: u64) -> u64 {
        self.statuses
            .as_deref()
            .and_then(|statuses| statuses.iter().find(|s| s.group_id == group_id))
            .map_or(0, |s| s.term)
    }

    /// Resolve `vshard_id` against this snapshot, with `routing` as the hint fallback.
    pub fn resolve(
        &self,
        vshard_id: u32,
        local_node_id: u64,
        routing: Option<&RoutingTable>,
    ) -> RouteDecision {
        let leader = |group_id: u64| self.leader_of(group_id);
        let live_lookup: Option<&dyn Fn(u64) -> u64> = if self.statuses.is_some() {
            Some(&leader)
        } else {
            None
        };
        resolve_decision(vshard_id, local_node_id, routing, live_lookup)
    }
}

/// Resolve `vshard_id` to a `RouteDecision` against live Raft leadership.
///
/// Takes the Raft snapshot first and the routing guard second. The guard drops on return.
pub fn resolve_live_decision(state: &SharedState, vshard_id: u32) -> RouteDecision {
    let live = LiveLeaders::snapshot(state);
    let routing = state
        .cluster_routing
        .as_ref()
        .map(|lock| lock.read().unwrap_or_else(|p| p.into_inner()));
    live.resolve(vshard_id, state.node_id, routing.as_deref())
}

#[cfg(test)]
#[path = "live_leaders_tests.rs"]
mod tests;
