// SPDX-License-Identifier: BUSL-1.1

//! The Control Plane side of the graph node and edge gauges.
//!
//! Each Data Plane core counts its own share of the graph
//! (`MetaOp::RefreshGraphCount`). A core cannot tell which vShards its node
//! hosts. A node stores a dual-homed edge on both endpoint homes, so a node
//! that hosts only the destination's home still holds the source node. Each
//! pass therefore sends every local core the vShards this node hosts, and a
//! core counts only those homes.

use std::time::Duration;

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};

use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId, VShardId};

/// How often the gauges are counted again. A count walks every node and edge
/// of every core's CSR, so it runs on this period, never per write.
pub const GRAPH_COUNT_PERIOD: Duration = Duration::from_secs(10);

/// The vShards this node hosts: every vShard of each Raft group this node is
/// a member of. A node with no cluster routing hosts every vShard.
pub fn hosted_vshards(state: &SharedState) -> Vec<u32> {
    match state.cluster_routing.as_ref() {
        Some(routing) => {
            crate::control::cluster::start_raft_helpers::hosted_vshards(routing, state.node_id)
        }
        None => (0..VShardId::COUNT).collect(),
    }
}

/// Send every local core the vShards this node hosts. Each core counts its
/// share against that set and moves the gauges by the change.
pub async fn refresh_graph_count(state: &SharedState) -> crate::Result<()> {
    let plan = PhysicalPlan::Meta(MetaOp::RefreshGraphCount {
        hosted_vshards: hosted_vshards(state),
    });
    crate::control::server::broadcast::broadcast_to_all_cores(
        state,
        TenantId::new(0),
        DatabaseId::DEFAULT,
        plan,
        TraceId::generate(),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
#[path = "graph_refresh_tests.rs"]
mod tests;
