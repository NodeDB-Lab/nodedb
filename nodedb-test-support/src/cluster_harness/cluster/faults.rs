// SPDX-License-Identifier: BUSL-1.1

//! Directional link partitions, deterministic packet drops, and artificial
//! inter-node latency on a [`TestCluster`].

use std::sync::Arc;
use std::time::Duration;

use nodedb_cluster::NexarTransport;

use super::TestCluster;

impl TestCluster {
    /// Look up the cluster transport for `node_id`.
    fn transport_for(&self, node_id: u64) -> &Arc<NexarTransport> {
        self.nodes
            .iter()
            .find(|node| node.node_id == node_id)
            .unwrap_or_else(|| panic!("node {node_id} is not a cluster member"))
            .shared
            .cluster_transport
            .as_ref()
            .unwrap_or_else(|| panic!("node {node_id} has no cluster transport"))
    }

    /// Sever the directional link `from_node_id -> to_node_id`.
    ///
    /// Outbound RPCs and inbound-stream replies from `from_node_id` to
    /// `to_node_id` fail with a transport error until [`Self::heal_link`] is
    /// called. Traffic in the reverse direction (`to_node_id -> from_node_id`)
    /// is unaffected unless severed separately.
    pub fn sever_link(&self, from_node_id: u64, to_node_id: u64) {
        self.transport_for(from_node_id).sever(to_node_id);
    }

    /// Heal the directional link `from_node_id -> to_node_id`.
    pub fn heal_link(&self, from_node_id: u64, to_node_id: u64) {
        self.transport_for(from_node_id).heal(to_node_id);
    }

    /// Sever traffic in both directions between `a` and `b`.
    pub fn sever_bidirectional(&self, a: u64, b: u64) {
        self.sever_link(a, b);
        self.sever_link(b, a);
    }

    /// Heal traffic in both directions between `a` and `b`.
    pub fn heal_bidirectional(&self, a: u64, b: u64) {
        self.heal_link(a, b);
        self.heal_link(b, a);
    }

    /// Deterministically drop every `every`-th outbound send attempt on every
    /// cluster node (`0` disables).
    pub fn set_drop_every(&self, every: u64) {
        for node in &self.nodes {
            if let Some(transport) = node.shared.cluster_transport.as_ref() {
                transport.set_drop_every(every);
            }
        }
    }

    /// Delay every outbound send attempt on every cluster node by `delay`
    /// (`Duration::ZERO` disables).
    pub fn set_delay(&self, delay: Duration) {
        for node in &self.nodes {
            if let Some(transport) = node.shared.cluster_transport.as_ref() {
                transport.set_delay(delay);
            }
        }
    }

    /// Clear all severed links, drop cadences, and artificial delays across
    /// every node in the cluster.
    pub fn clear_faults(&self) {
        for node in &self.nodes {
            if let Some(transport) = node.shared.cluster_transport.as_ref() {
                transport.clear_faults();
            }
        }
    }
}
