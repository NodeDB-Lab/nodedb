// SPDX-License-Identifier: BUSL-1.1

//! Descriptor lease garbage collection for nodes that left the cluster.
//!
//! A crashed node's leases are never TTL-pruned from `MetadataCache.leases`
//! (only a `DescriptorLeaseRelease` entry removes them), so every DDL drain
//! on those descriptors times out forever. The durable leave cleanup
//! (`lease::leave_cleanup`) runs this module. The metadata leader's periodic sweep in
//! `nodedb-cluster` is the safety net for non-member and SWIM-Dead holders.

use nodedb_cluster::DescriptorId;

use crate::control::lease::release::LeaseReleaseHandle;
use crate::control::state::SharedState;

/// Propose `DescriptorLeaseRelease` for every lease held by `node_id`.
/// No-op if the cache has no entries for that node (idempotent vs. the
/// periodic sweep). Awaits the local applied watermark like the normal
/// release path.
pub(crate) async fn gc_leases_for_node(
    shared: &SharedState,
    node_id: u64,
) -> Result<(), crate::Error> {
    let ids: Vec<DescriptorId> = {
        let cache = shared
            .metadata_cache
            .read()
            .unwrap_or_else(|p| p.into_inner());
        cache
            .leases
            .keys()
            .filter(|(_, holder)| *holder == node_id)
            .map(|(id, _)| id.clone())
            .collect()
    };
    if ids.is_empty() {
        return Ok(());
    }
    LeaseReleaseHandle::from_shared(shared)?
        .release_for_node(node_id, ids)
        .await
}

/// End every active drain whose proposer is no longer in the topology.
///
/// The periodic backstop for the `TopologyChange::Leave` hook: a drain end
/// that hook failed to apply is retried here. A node that is only suspected
/// Dead stays in the topology, so its drains stay: it can still be running
/// the DDL they protect. A state no boot wired has no topology and no foreign
/// proposer.
pub(crate) async fn end_orphaned_drains(shared: &SharedState) {
    let Some(topology) = shared.cluster_topology.as_ref() else {
        return;
    };
    let orphaned: Vec<u64> = {
        let topology = topology.read().unwrap_or_else(|p| p.into_inner());
        let mut proposers: Vec<u64> = shared
            .lease_drain
            .snapshot()
            .into_iter()
            .map(|(_, _, entry)| entry.proposer_node_id)
            .filter(|node_id| !topology.contains(*node_id))
            .collect();
        proposers.sort_unstable();
        proposers.dedup();
        proposers
    };
    for node_id in orphaned {
        end_drains_for_node(shared, node_id).await;
    }
}

/// Propose `DescriptorDrainEnd` for every active drain `node_id` proposed.
///
/// Runs only for a node that left the topology: it can never end its own
/// drains, and it runs no DDL any more. A drain whose end does not apply
/// stays active and is logged.
pub(crate) async fn end_drains_for_node(shared: &SharedState, node_id: u64) {
    for (id, owner) in shared.lease_drain.proposed_by(node_id) {
        if let Err(error) = super::end_drain_async(shared, id.clone(), owner.clone()).await {
            tracing::warn!(
                node_id,
                descriptor = ?id,
                ?owner,
                %error,
                "drain end for a node that left did not apply"
            );
        }
    }
}

#[cfg(test)]
#[path = "gc_tests.rs"]
mod tests;
