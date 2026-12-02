// SPDX-License-Identifier: BUSL-1.1

//! Data-Plane-facing [`SnapshotApplier`] implementation for the Raft snapshot
//! RECEIVE path.
//!
//! `nodedb-cluster` defines the [`nodedb_cluster::SnapshotApplier`] trait but
//! cannot depend on `nodedb` (circular), so the host crate supplies this
//! implementation. The install-snapshot finalize path calls it on the FOLLOWER
//! after staging the snapshot and before advancing Raft.
//!
//! The per-group snapshot bytes are the vshard-filtered `TenantDataSnapshot`
//! the leader's `DataPlaneSnapshotBuilder` ships. The install:
//!
//! 0. waits until this node's metadata group applied the snapshot's
//!    `metadata_floor`, the same hold a live replicated write takes. A new
//!    collection incarnation clears its storage when it applies, so the clear
//!    runs before the snapshot's rows of that incarnation land, never after.
//!    The wait is bounded: a group 0 snapshot this node still needs can queue
//!    behind this install, so a lagging node refuses the install and the
//!    leader resends it. It then holds the departure fence on the group's
//!    vShards until it settles: a running departure purge of any of them
//!    ends first, and no purge of them starts meanwhile
//!    ([`crate::control::cluster::vshard_departure::fence`]);
//! 1. splits the snapshot into one share per local core, routed the way live
//!    writes route ([`crate::control::cluster::snapshot_install::split`]);
//! 2. appends and fsyncs the WAL install barrier, so restart replay never
//!    applies a pre-install record over the installed state
//!    ([`crate::control::cluster::snapshot_install::barrier`]);
//! 3. sends every core its share and its clear list as a
//!    `MetaOp::RestoreTenantSnapshot` with `replace_mode: true`, so a Raft
//!    install replaces local state instead of failing against it. Each core
//!    checkpoints its memory-only engines before it answers, so an
//!    acknowledged install survives a restart without the WAL;
//! 4. settles only after every core acknowledged: rebinds the PK→surrogate
//!    identities and takes the group's tenant write marks.
//!
//! Any error returns a [`SnapshotInstallError`]. The caller then leaves the
//! Raft boundary and durable floor unmoved. A re-install clears every core
//! first, so it converges from whatever share a failed attempt left.
//!
//! Metadata group 0 ships a [`crate::control::cluster::metadata_image`]
//! image instead, installed by
//! [`crate::control::cluster::metadata_image::install_metadata_image`].

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::cluster::metadata_image::RaftOwnedState;
use crate::control::cluster::snapshot_install::{
    CoreMap, CoreShares, SettleStep, SnapshotInstallError, append_install_barrier,
    append_install_marker, clear_targets_per_core, group_collections, install_on_every_core,
    split_by_core,
};
use crate::control::state::SharedState;
use crate::types::TenantDataSnapshot;
use nodedb_cluster::METADATA_GROUP_ID;
use nodedb_physical::physical_plan::MetaOp;

/// Per-group snapshot apply dispatch timeout (mirrors the restore orchestrator's
/// node timeout and the snapshot builder's per-tenant timeout).
const SNAPSHOT_APPLY_TIMEOUT: Duration = Duration::from_secs(120);

/// How long an install waits for this node's metadata group to reach the
/// snapshot's floor before it refuses the install.
const METADATA_FLOOR_WAIT: Duration = Duration::from_secs(10);

/// Applies received per-group snapshots to the local Data Plane on the Raft
/// snapshot RECEIVE path.
pub struct DataPlaneSnapshotApplier {
    pub(super) shared: Arc<SharedState>,
    /// What a group 0 image install needs beyond `shared`. `None` on an
    /// applier built for data groups only.
    pub(super) metadata: Option<MetadataInstallParts>,
    /// The Calvin sequencer group's snapshot store. `None` on an applier
    /// built for data groups only.
    pub(super) sequencer:
        Option<Arc<crate::control::cluster::sequencer_snapshot::SequencerSnapshotStore>>,
}

/// The state a group 0 image install writes that `SharedState` does not hold.
pub(super) struct MetadataInstallParts {
    /// The cluster catalog the image writes routing and epoch into.
    pub(super) cluster_catalog: Arc<nodedb_cluster::ClusterCatalog>,
    /// Registries the Raft wiring owns that the image reloads.
    pub(super) raft: RaftOwnedState,
}

impl DataPlaneSnapshotApplier {
    /// Construct an applier bound to the node's shared state. It installs
    /// data-group snapshots only.
    pub fn new(shared: Arc<SharedState>) -> Self {
        Self {
            shared,
            metadata: None,
            sequencer: None,
        }
    }

    /// Let this applier install sequencer-group snapshots through `store`.
    #[must_use]
    pub fn with_sequencer(
        mut self,
        store: Arc<crate::control::cluster::sequencer_snapshot::SequencerSnapshotStore>,
    ) -> Self {
        self.sequencer = Some(store);
        self
    }

    /// Let this applier install group 0 images too.
    pub fn with_metadata(
        mut self,
        cluster_catalog: Arc<nodedb_cluster::ClusterCatalog>,
        raft: RaftOwnedState,
    ) -> Self {
        self.metadata = Some(MetadataInstallParts {
            cluster_catalog,
            raft,
        });
        self
    }

    /// Install a non-empty data-group snapshot on every local core, then
    /// settle its Control-Plane state.
    pub async fn install(
        &self,
        group_id: u64,
        snapshot_bytes: &[u8],
    ) -> Result<(), SnapshotInstallError> {
        self.install_within(group_id, snapshot_bytes, METADATA_FLOOR_WAIT)
            .await
    }

    /// [`Self::install`], waiting at most `floor_wait` for the metadata floor.
    pub(super) async fn install_within(
        &self,
        group_id: u64,
        snapshot_bytes: &[u8],
        floor_wait: Duration,
    ) -> Result<(), SnapshotInstallError> {
        let snap: TenantDataSnapshot =
            zerompk::from_msgpack(snapshot_bytes).map_err(|e| SnapshotInstallError::Decode {
                group_id,
                detail: e.to_string(),
            })?;
        // Before the catalog and routing reads below: both come from the
        // metadata group, and the floor brings them to the builder's view.
        self.await_metadata_floor(group_id, snap.metadata_floor, floor_wait)
            .await?;

        let group_vshards = self.group_vshards(group_id)?;
        // Held to the end: a departure purge removes no row this install
        // writes.
        let _fenced = self
            .shared
            .departure_fence
            .begin_install(&group_vshards)
            .await;
        let cores = {
            let dispatcher = self
                .shared
                .dispatcher
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            CoreMap::from_router(dispatcher.router())
        };
        let CoreShares {
            per_core,
            surrogate_pk,
            group_write_marks,
            proposal_keys,
            proposal_keys_complete_from,
            cut_index,
            event_lane,
            calvin,
            redo_streams,
        } = split_by_core(group_id, snap, &cores)?;
        // Refused before any core changes: storage installed without its
        // Calvin cut will hold Calvin transactions no applied state names.
        let calvin = calvin.ok_or(SnapshotInstallError::NoCalvinCut { group_id })?;

        let collections =
            group_collections(group_id, self.shared.credentials.catalog(), &group_vshards)?;
        let clears = clear_targets_per_core(group_id, &collections, &cores)?;
        // Every core replaces its array cells and graph edges of the group's
        // vShards. A store with none of them stays as it is.
        let mut vshards: Vec<u32> = group_vshards.iter().copied().collect();
        vshards.sort_unstable();

        let plans = per_core
            .into_iter()
            .zip(clears)
            .enumerate()
            .map(|(core_id, (share, collections_to_clear))| {
                let snapshot =
                    zerompk::to_msgpack_vec(&share).map_err(|e| SnapshotInstallError::Encode {
                        group_id,
                        core_id,
                        detail: e.to_string(),
                    })?;
                Ok(PhysicalPlan::Meta(MetaOp::RestoreTenantSnapshot {
                    tenant_id: 0,
                    snapshot,
                    replace_mode: true,
                    collections_to_clear,
                    group_vshards: vshards.clone(),
                }))
            })
            .collect::<Result<Vec<_>, SnapshotInstallError>>()?;

        append_install_barrier(&self.shared.wal, group_id, &collections)?;
        install_on_every_core(&self.shared, group_id, plans, SNAPSHOT_APPLY_TIMEOUT).await?;
        // The installed rows can hold another mode than the core held. A
        // Register resolves the mode from the record the snapshot carried.
        self.refresh_converted_modes(group_id, &collections).await?;
        // The installed rows ride no WAL record: the install is a boundary a
        // point-in-time restore starts after, from a base this forces.
        append_install_marker(&self.shared.wal, group_id)?;
        // After the install marker: boot recovery drops the vShards' applied
        // markers from before it, and this replaces the rest.
        crate::control::cluster::calvin_snapshot::install_calvin_cut(
            &self.shared,
            group_id,
            &group_vshards,
            calvin,
        )?;
        // After the install marker too: boot drops the group's earlier streams
        // there and rebuilds these.
        self.shared
            .redo_chunks
            .install_group(group_id, redo_streams)
            .await
            .map_err(|source| SnapshotInstallError::Settle {
                group_id,
                step: SettleStep::RedoStreams,
                source: source.into(),
            })?;
        crate::control::pitr::force_base_after_install(&self.shared);
        self.settle(
            group_id,
            &surrogate_pk,
            &group_write_marks,
            &proposal_keys,
            proposal_keys_complete_from,
        )?;
        // The snapshot's trigger actions and messages, so this node can own
        // the group's firing and delivery without skipping an event.
        crate::event::trigger::lane::snapshot::install(
            &self.shared,
            &group_vshards,
            cut_index,
            event_lane,
        )
        .map_err(|source| SnapshotInstallError::Settle {
            group_id,
            step: SettleStep::EventLane,
            source,
        })?;
        // The snapshot holds every entry through its cut, which is at or
        // above its Raft index. The entries between the two reach the apply
        // loop from the log, and it concludes them without applying. Recorded
        // while the install holds the group's apply gate, so no such entry
        // starts before it.
        if let Some(tracker) = self.shared.propose_tracker.get() {
            tracker.cover_through(group_id, cut_index);
        }
        // Last: the group's streams here are the snapshot's now, so a
        // snapshot this node owed the group is paid. An install that fails
        // earlier leaves the debt, and the group keeps requiring one.
        self.shared
            .redo_chunks
            .settle_owed(self.shared.credentials.catalog(), group_id)
            .map_err(|source| SnapshotInstallError::Settle {
                group_id,
                step: SettleStep::RedoStreams,
                source,
            })?;
        Ok(())
    }

    /// Wait until this node's metadata group applied `floor`, for at most
    /// `limit`. `0` holds nothing.
    async fn await_metadata_floor(
        &self,
        group_id: u64,
        floor: u64,
        limit: Duration,
    ) -> Result<(), SnapshotInstallError> {
        let watcher = self.shared.applied_index_watcher(METADATA_GROUP_ID);
        if floor == 0 || watcher.current() >= floor {
            return Ok(());
        }
        let outcome = watcher
            .wait_for_async(floor, std::time::Instant::now() + limit)
            .await;
        match outcome {
            nodedb_cluster::WaitOutcome::Reached => Ok(()),
            nodedb_cluster::WaitOutcome::TimedOut | nodedb_cluster::WaitOutcome::GroupGone => {
                Err(SnapshotInstallError::MetadataBehind {
                    group_id,
                    floor,
                    applied: watcher.current(),
                })
            }
        }
    }

    /// The group's vShards in the LOCAL routing table, resolved exactly as the
    /// builder resolves them. No routing table or an ownerless group
    /// yields an empty set, so nothing is cleared: such a node has no stale
    /// state to remove.
    fn group_vshards(&self, group_id: u64) -> Result<HashSet<u32>, SnapshotInstallError> {
        match self.shared.cluster_routing.as_ref() {
            Some(routing) => {
                let table = routing
                    .read()
                    .map_err(|_| SnapshotInstallError::RoutingPoisoned { group_id })?;
                Ok(table.vshards_for_group(group_id).into_iter().collect())
            }
            None => Ok(HashSet::new()),
        }
    }
}
