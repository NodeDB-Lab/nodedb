// SPDX-License-Identifier: BUSL-1.1

//! This core's share of the graph node and edge gauges.
//!
//! The CSR holds a dual-homed edge on both endpoint homes, and an endpoint
//! node on every core that holds one of its edges. A node that hosts only the
//! destination's home still holds the source node. A core therefore counts
//! only the homes this node hosts and that route to the core: such a node,
//! and its out-edges, which are the edges it owns.
//!
//! The Data Plane has no record of which vShards its node hosts. The Control
//! Plane sends the hosted set with each `MetaOp::RefreshGraphCount`.

use std::collections::HashSet;

use crate::bridge::envelope::Response;
use crate::control::metrics::GraphCount;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::{RecordHomes, VShardId, core_for_vshard};

impl CoreLoop {
    /// `MetaOp::RefreshGraphCount`: count this core's share of the graph
    /// against `hosted_vshards` and move the gauges by the change.
    pub(in crate::data::executor) fn execute_refresh_graph_count(
        &mut self,
        task: &ExecutionTask,
        hosted_vshards: &[u32],
    ) -> Response {
        self.refresh_graph_count(hosted_vshards);
        self.response_ok(task)
    }

    /// Count this core's graph against `hosted_vshards` and move the gauges
    /// by the change since the share this core last reported.
    pub(in crate::data::executor) fn refresh_graph_count(&mut self, hosted_vshards: &[u32]) {
        let Some(metrics) = self.metrics.clone() else {
            return;
        };
        let count = self.hosted_graph_count(hosted_vshards);
        metrics.update_graph_stats(self.maintenance.graph_count, count);
        self.maintenance.graph_count = count;
    }

    /// The nodes with a live edge, and the live out-edges of those nodes,
    /// whose home vShard is in `hosted_vshards` and routes to this core.
    /// Counts across every `(database, tenant)` CSR partition.
    pub(in crate::data::executor) fn hosted_graph_count(
        &self,
        hosted_vshards: &[u32],
    ) -> GraphCount {
        let num_cores = self.redo_apply.num_cores;
        let hosted: HashSet<u32> = hosted_vshards
            .iter()
            .copied()
            .filter(|&vshard| core_for_vshard(VShardId::new(vshard), num_cores) == self.core_id)
            .collect();
        let mut count = GraphCount::default();
        if hosted.is_empty() {
            return count;
        }
        for (_, csr) in self.csr.iter() {
            let nodes = u32::try_from(csr.node_count()).unwrap_or(u32::MAX);
            for id in 0..nodes {
                let home = RecordHomes::edge_owner(csr.node_name_raw(id));
                if !hosted.contains(&home.as_u32()) {
                    continue;
                }
                let out = csr.out_degree_raw(id) as u64;
                count.edges = count.edges.saturating_add(out);
                if out > 0 || csr.in_degree_raw(id) > 0 {
                    count.nodes = count.nodes.saturating_add(1);
                }
            }
        }
        count
    }
}

#[cfg(test)]
#[path = "graph_count_tests.rs"]
mod tests;
