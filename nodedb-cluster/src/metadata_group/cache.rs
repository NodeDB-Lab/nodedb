// SPDX-License-Identifier: BUSL-1.1

//! Per-node in-memory view of the replicated metadata state.
//!
//! The cache tracks everything `nodedb-cluster` natively understands:
//! the applied raft index, the HLC watermark, topology / routing
//! change history, descriptor leases, and cluster version. It
//! **does not** maintain per-DDL-object descriptor state — that
//! lives on the host side via
//! `nodedb::control::catalog_entry::CatalogEntry::apply_to` writing
//! into `SystemCatalog` redb. The `CatalogDdl { payload }` variant
//! is opaque here: the cache tracks its applied index and forwards
//! the payload to the host's `MetadataCommitApplier`.

use std::collections::HashMap;

use nodedb_types::Hlc;
use tracing::{debug, info, warn};

use crate::error::{ClusterError, MigrationCheckpointError};
use crate::metadata_group::compensation::Compensation;
use crate::metadata_group::descriptors::{DescriptorId, DescriptorLease};
use crate::metadata_group::entry::{MetadataEntry, RoutingChange, TopologyChange};
use crate::metadata_group::migration_state::{
    MigrationPhaseTag, PersistedMigrationCheckpoint, SharedMigrationStateTable,
};
use crate::routing::RoutingTable;

/// In-memory view of the committed metadata state.
#[derive(Debug, Default)]
pub struct MetadataCache {
    pub applied_index: u64,
    pub last_applied_hlc: Hlc,

    /// `(descriptor_id, node_id) -> lease`.
    pub leases: HashMap<(DescriptorId, u64), DescriptorLease>,

    /// Topology mutations applied so far.
    pub topology_log: Vec<TopologyChange>,
    pub routing_log: Vec<RoutingChange>,

    pub cluster_version: u16,

    /// Monotonically-increasing count of committed `CatalogDdl`
    /// entries. Exposed for tests and metrics — planners read
    /// catalog state through the host-side `SystemCatalog`, not
    /// this counter.
    pub catalog_entries_applied: u64,
}

impl MetadataCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// Advance the applied-index watermark past a committed Raft no-op (a
    /// leader-transition entry with no `MetadataEntry` payload).
    ///
    /// A no-op mutates no cache state, but it IS applied, so the cache watermark
    /// must move in lockstep with the Raft applied index the tick loop reports.
    /// Otherwise the startup applied-index sanity check reads `cache_applied` <
    /// `watcher_current` and fails the boot with a spurious gap — which is
    /// exactly what happens on a fresh single-node start, where every group's
    /// first committed entry is an election no-op at index 1. Monotonic: never
    /// regresses the watermark.
    pub fn advance_applied_index(&mut self, index: u64) {
        if index > self.applied_index {
            self.applied_index = index;
        }
    }

    /// Apply a committed entry. Idempotent by `applied_index`:
    /// entries at or below the current watermark are ignored.
    pub fn apply(&mut self, index: u64, entry: &MetadataEntry) {
        if index != 0 && index <= self.applied_index {
            debug!(
                index,
                watermark = self.applied_index,
                "metadata cache: skipping already-applied entry"
            );
            return;
        }
        if index > self.applied_index {
            self.applied_index = index;
        }

        self.apply_inner(entry);
    }

    fn apply_inner(&mut self, entry: &MetadataEntry) {
        match entry {
            MetadataEntry::CatalogDdl { payload: _ } | MetadataEntry::CatalogDdlAudited { .. } => {
                // Opaque to the cluster crate. The host-side applier
                // decodes the payload and writes through to
                // `SystemCatalog`. We just count it — both DDL
                // shapes contribute to `catalog_entries_applied`.
                self.catalog_entries_applied += 1;
            }
            // The applied-epoch mark lives on the node's epoch state, not in
            // the cache history; nothing to record here.
            MetadataEntry::ClusterEpochBump { .. } => {}
            MetadataEntry::TopologyChange(change) => self.topology_log.push(change.clone()),
            MetadataEntry::RoutingChange(change) => self.routing_log.push(change.clone()),

            MetadataEntry::ClusterVersionBump { from, to } => {
                if *from != self.cluster_version && self.cluster_version != 0 {
                    warn!(
                        expected = self.cluster_version,
                        got = *from,
                        "cluster version bump mismatch"
                    );
                }
                self.cluster_version = *to;
            }

            MetadataEntry::DescriptorLeaseGrant(lease) => {
                if lease.expires_at > self.last_applied_hlc {
                    self.last_applied_hlc = lease.expires_at;
                }
                self.leases
                    .insert((lease.descriptor_id.clone(), lease.node_id), lease.clone());
            }
            MetadataEntry::DescriptorLeaseRelease {
                node_id,
                descriptor_ids,
            } => {
                for id in descriptor_ids {
                    self.leases.remove(&(id.clone(), *node_id));
                }
            }
            // Drain state is host-side (lives in
            // `nodedb::control::lease::DescriptorDrainTracker`);
            // the cluster-side cache only folds the drain expiry into
            // `last_applied_hlc`.
            MetadataEntry::DescriptorDrainStart { expires_at, .. } => {
                if *expires_at > self.last_applied_hlc {
                    self.last_applied_hlc = *expires_at;
                }
            }
            MetadataEntry::DescriptorDrainEnd { .. } => {}
            MetadataEntry::DdlPrepareAcquire { .. } | MetadataEntry::DdlPrepareRelease { .. } => {
                // Host-side state: the production applier persists the owner.
            }
            MetadataEntry::DdlPrepared { .. } => {
                // The host-side applier unwraps and fences this entry. The cache
                // owns no preparation outcome state.
            }
            MetadataEntry::DdlPendingPropose { .. }
            | MetadataEntry::DdlPendingFinalize { .. }
            | MetadataEntry::DdlPendingCancel { .. } => {
                // Host-side only: the production applier owns and persists
                // the pending-DDL table. The cluster cache has no state to
                // track beyond `applied_index`.
            }
            MetadataEntry::CaTrustChange { .. } => {
                // CA trust mutations are host-side only: the production
                // applier in the nodedb crate writes/deletes
                // `tls/ca.d/<fp>.crt` and rebuilds the rustls config.
                // Cluster cache has nothing to track.
            }
            MetadataEntry::SyncProducerRegister { .. } => {
                // host-side only: the production applier calls
                // `SyncProducerRegistry::apply_register` on every node.
            }
            MetadataEntry::SyncProducerFence { .. } => {
                // host-side only: the production applier calls
                // `SyncProducerRegistry::apply_fence` on every node.
            }
            MetadataEntry::SyncPeerBind { .. } => {
                // host-side only: the production applier calls
                // `SyncProducerRegistry::apply_bind_peer` on every node.
            }
            MetadataEntry::SurrogateAlloc { .. } => {
                // Surrogate HWM advance is host-side only: the production
                // applier calls `SurrogateRegistry::restore_hwm`. The
                // cluster cache has no surrogate state to track.
            }
            MetadataEntry::SurrogateReserve { .. } => {
                // Surrogate batch reservation is host-side only: the
                // production applier advances the global watermark via
                // `SurrogateRegistry::reserve_from_global` on every node
                // and installs the batch on the owning node. The cluster
                // cache has no surrogate state to track.
            }
            MetadataEntry::EnrollmentPreauthorization { .. }
            | MetadataEntry::EnrollmentPreauthorizationRevoke { .. } => {}
            // Host-side only: the production applier advances the database
            // high-watermark and hands the id to the requesting node.
            MetadataEntry::DatabaseIdReserve { .. } => {}
            // Host-side only: the production applier records the point and
            // cuts every group this node hosts.
            MetadataEntry::RestorePoint { .. } => {}
            // Host-side only: the production applier installs the cut's catalog
            // entries and raises the mirror's cut state.
            MetadataEntry::MirrorCut { .. } => {}
            MetadataEntry::JoinTokenTransition { .. } => {
                // Token lifecycle transitions are enforced by the bootstrap-
                // listener handler at apply time. The cluster cache records
                // the applied index but carries no per-token state — the
                // host-side token store is authoritative.
            }
            MetadataEntry::Batch { entries } => {
                for sub in entries {
                    self.apply_inner(sub);
                }
            }
            // Migration checkpoint/abort upserts are handled by the
            // live-state applier (`CacheApplier`) which holds the
            // `SharedMigrationStateTable` handle. The cache itself
            // has no migration state to track beyond applied_index.
            MetadataEntry::MigrationCheckpoint { .. } => {}
            MetadataEntry::MigrationAbort { .. } => {}
            // Advances the archive frontier only.
            MetadataEntry::ArchiveMark => {}
        }
    }
}

// ── Migration live-state application helpers ─────────────────────────────────

/// Apply a `MigrationCheckpoint` entry against the shared state table.
///
/// Returns `Err` on CRC32C mismatch (fatal — corruption is louder than data
/// loss) and on storage failures. Idempotent: if
/// `(migration_id, phase, attempt)` is already present, the call is a no-op.
pub fn apply_migration_checkpoint(
    table: &SharedMigrationStateTable,
    migration_id: uuid::Uuid,
    _phase: MigrationPhaseTag,
    attempt: u32,
    payload: crate::metadata_group::migration_state::MigrationCheckpointPayload,
    expected_crc: u32,
    ts_ms: u64,
) -> Result<(), ClusterError> {
    // Validate CRC32C against the encoded payload bytes.
    let actual_crc = payload.crc32c()?;
    if actual_crc != expected_crc {
        return Err(ClusterError::MigrationCheckpoint(
            MigrationCheckpointError::Crc32cMismatch {
                migration_id,
                expected: expected_crc,
                actual: actual_crc,
            },
        ));
    }

    let row = PersistedMigrationCheckpoint {
        migration_id: migration_id.hyphenated().to_string(),
        attempt,
        payload,
        crc32c: actual_crc,
        ts_ms,
    };

    let mut guard = table.lock().unwrap_or_else(|p| p.into_inner());
    guard.upsert(row)
}

/// Apply a `MigrationAbort` entry against the shared state table and
/// live routing table.
///
/// Applies each compensation in order; any failure is fatal (no
/// warn-and-continue — a partial abort is as broken as a partial commit).
/// On success, removes the migration row from the state table.
pub fn apply_migration_abort(
    table: &SharedMigrationStateTable,
    routing: Option<&std::sync::Arc<std::sync::RwLock<RoutingTable>>>,
    migration_id: uuid::Uuid,
    reason: &str,
    compensations: &[Compensation],
) -> Result<(), ClusterError> {
    info!(
        migration_id = %migration_id,
        reason,
        steps = compensations.len(),
        "applying migration abort"
    );

    for (step, comp) in compensations.iter().enumerate() {
        apply_compensation(routing, step, migration_id, comp)?;
    }

    let mut guard = table.lock().unwrap_or_else(|p| p.into_inner());
    guard.remove(&migration_id)
}

fn apply_compensation(
    routing: Option<&std::sync::Arc<std::sync::RwLock<RoutingTable>>>,
    step: usize,
    migration_id: uuid::Uuid,
    comp: &Compensation,
) -> Result<(), ClusterError> {
    let Some(live) = routing else {
        // No routing handle attached — log and treat as success.
        // This path is only reachable in unit tests without live state.
        debug!(
            migration_id = %migration_id,
            step,
            ?comp,
            "compensation: no live routing handle, skipping"
        );
        return Ok(());
    };

    let mut rt = live.write().unwrap_or_else(|p| p.into_inner());
    match comp {
        Compensation::RemoveLearner { group_id, peer_id }
        | Compensation::RemoveVoter { group_id, peer_id } => {
            rt.remove_group_member(*group_id, *peer_id);
        }
        Compensation::RestoreLeaderHint { group_id, peer_id } => {
            // The compensation carries no term. It never replaces a hint a
            // Raft observation or redirect wrote since.
            rt.set_leader(*group_id, *peer_id);
        }
        Compensation::RemoveGhostStub { vshard_id: _ } => {
            // Ghost stub removal is handled by the caller's ghost_table;
            // the routing table has no ghost state.
        }
    }
    drop(rt);

    debug!(
        migration_id = %migration_id,
        step,
        ?comp,
        "compensation applied"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_applies_all_sub_entries_at_nonzero_index() {
        let mut cache = MetadataCache::new();
        let batch = MetadataEntry::Batch {
            entries: vec![
                MetadataEntry::CatalogDdl {
                    payload: vec![1, 2, 3],
                },
                MetadataEntry::ClusterVersionBump { from: 0, to: 4 },
                MetadataEntry::TopologyChange(TopologyChange::PromoteToVoter { node_id: 7 }),
                MetadataEntry::Batch {
                    entries: vec![
                        MetadataEntry::CatalogDdl { payload: vec![4] },
                        MetadataEntry::RoutingChange(RoutingChange::LeadershipTransfer {
                            group_id: 2,
                            new_leader_node_id: 7,
                        }),
                    ],
                },
            ],
        };

        cache.apply(5, &batch);

        assert_eq!(cache.applied_index, 5);
        assert_eq!(cache.catalog_entries_applied, 2);
        assert_eq!(cache.cluster_version, 4);
        assert_eq!(cache.topology_log.len(), 1);
        assert_eq!(cache.routing_log.len(), 1);

        // Re-delivery at the same or lower index remains idempotent.
        cache.apply(5, &batch);
        cache.apply(3, &batch);
        assert_eq!(cache.catalog_entries_applied, 2);
        assert_eq!(cache.topology_log.len(), 1);
        assert_eq!(cache.routing_log.len(), 1);
    }
}
