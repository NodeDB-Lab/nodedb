// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use crate::types::VShardId;

/// Maps virtual shards to Data Plane core IDs.
///
/// vShards are distributed round-robin across this node's cores. Which node
/// owns a vShard is the cluster routing table's concern, not this map's.
pub struct VShardRouter {
    /// vShard -> core ID mapping. Core ID is the index into the Data Plane
    /// core array (0..data_plane_cores-1).
    routes: HashMap<VShardId, usize>,
    num_cores: usize,
}

impl VShardRouter {
    /// Create a round-robin router over `num_cores` cores.
    pub fn round_robin(num_cores: usize) -> Self {
        let mut routes = HashMap::with_capacity(VShardId::COUNT as usize);
        for i in 0..VShardId::COUNT {
            let vshard = VShardId::new(i);
            routes.insert(vshard, crate::types::core_for_vshard(vshard, num_cores));
        }
        Self { routes, num_cores }
    }

    /// Resolve which core owns a vShard.
    pub fn resolve(&self, vshard: VShardId) -> Option<usize> {
        self.routes.get(&vshard).copied()
    }

    /// Number of Data Plane cores.
    pub fn num_cores(&self) -> usize {
        self.num_cores
    }

    /// Number of vShards assigned to a given core.
    pub fn shards_on_core(&self, core_id: usize) -> usize {
        self.routes.values().filter(|&&c| c == core_id).count()
    }
}

#[cfg(test)]
#[path = "vshard_tests.rs"]
mod tests;
