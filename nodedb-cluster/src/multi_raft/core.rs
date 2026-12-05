// SPDX-License-Identifier: BUSL-1.1

//! `MultiRaft` struct, constructors, group lifecycle and tick.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nodedb_raft::{RaftNode, Ready};

use crate::applied_watcher::GroupAppliedWatchers;
use crate::error::Result;
use crate::group_disk::StagedLogStorage;
use crate::routing::RoutingTable;

/// Multi-Raft coordinator managing multiple Raft groups on a single node.
///
/// This coordinator:
/// - Manages all Raft groups hosted on this node
/// - Batches heartbeats across groups sharing the same leader
/// - Routes incoming RPCs to the correct group
/// - Collects `Ready` output from all groups for the caller to execute
pub struct MultiRaft {
    /// This node's ID.
    pub(super) node_id: u64,
    /// Raft groups hosted on this node (group_id → RaftNode).
    ///
    /// Each group's storage stages its writes. The group's own writer thread
    /// makes them durable, never under this struct's lock.
    pub(super) groups: HashMap<u64, RaftNode<StagedLogStorage>>,
    /// Each mounted group's leadership, readable without this struct's lock.
    pub(super) leader_board: super::leader_board::LeaderBoard,
    /// Routing table (vShard → group mapping).
    ///
    /// This is the SAME `Arc<RwLock<RoutingTable>>` held by
    /// `ClusterState.routing` / `shared.cluster_routing`, so committed Raft
    /// conf-changes applied here (via `apply_conf_change`) write THROUGH to
    /// the one table the query/data plane reads. Raft is the convergence
    /// mechanism on every applying node (leader and follower).
    ///
    /// Lock order: this struct's mutex first, then this routing guard.
    /// See the lock-order section on [`RoutingTable`].
    pub(super) routing: Arc<RwLock<RoutingTable>>,
    /// Default election timeout range.
    pub(super) election_timeout_min: Duration,
    pub(super) election_timeout_max: Duration,
    /// Heartbeat interval.
    pub(super) heartbeat_interval: Duration,
    /// Auto-compaction threshold applied to every group created on this
    /// node. `None` (default) disables auto-compaction. See
    /// [`nodedb_raft::node::RaftConfig::log_compaction_threshold`].
    pub(super) log_compaction_threshold: Option<u64>,
    /// Data directory for persistent Raft log storage.
    pub(super) data_dir: PathBuf,
    /// Per-group count of `InstallSnapshot` transfers currently in flight.
    /// Compaction is deferred for any group with an active transfer so the
    /// snapshot boundary never advances mid-transfer.
    pub(super) in_flight_snapshots: Arc<crate::raft_loop::in_flight_snapshots::InFlightSnapshots>,
    /// Per-group gate that orders committed-entry applies against snapshot
    /// installs.
    pub(super) apply_gates: Arc<crate::raft_loop::apply_gate::GroupApplyGates>,
    /// Per-group named ceilings on log compaction. A group never compacts
    /// past its lowest ceiling, so no entry leaves the log before every owner
    /// released it.
    pub(super) compaction_ceilings: HashMap<u64, nodedb_raft::node::CompactionCeilings>,
    /// The node clock the metadata entries this node stamps as leader take
    /// their stamp from. `None` proposes them unstamped.
    pub(super) metadata_clock: Option<Arc<nodedb_types::HlcClock>>,
    /// The per-group applied watchers. A group mounted here seeds its
    /// watcher with the applied index it restored, because entries at or
    /// below it are never delivered again. `None` seeds nothing.
    pub(super) applied_watchers: Option<Arc<GroupAppliedWatchers>>,
    /// Decides whether a data group mounted here takes a snapshot before any
    /// log entry. `None` requires none.
    pub(super) snapshot_requirement: Option<SnapshotRequirement>,
    /// The highest cut floor, in epoch milliseconds, of any cut marker this
    /// node appended to its sequencer log. `0` for none. See
    /// [`super::sequencer_cut_floor`].
    pub(super) sequencer_cut_floor_ms: i64,
    /// Notified when any group's disk makes a batch durable. The Raft loop
    /// drives the groups on it, so a commit the disk completed does not wait
    /// for the next tick.
    pub(super) drive_signal: Arc<tokio::sync::Notify>,
    /// The fail-stopped disks of this node.
    pub(super) disk_halts: Arc<crate::group_disk::GroupDiskHalts>,
}

/// What this node's replica of a data group needs before it takes log
/// entries: nothing, a snapshot it may lead without, or a snapshot it must
/// not lead without. Called with the group id and the first index the
/// Calvin sequencer log still holds here, under the `MultiRaft` lock: it
/// must not take that lock.
pub type SnapshotRequirement = Arc<dyn Fn(u64, u64) -> nodedb_raft::ReplicaState + Send + Sync>;

/// Aggregated output from all Raft groups after a tick.
#[derive(Debug, Default)]
pub struct MultiRaftReady {
    /// Per-group ready output: (group_id, Ready).
    pub groups: Vec<(u64, Ready)>,
}

impl MultiRaftReady {
    pub fn is_empty(&self) -> bool {
        self.groups.iter().all(|(_gid, r)| r.is_empty())
    }

    /// Total committed entries across all groups.
    pub fn total_committed(&self) -> usize {
        self.groups
            .iter()
            .map(|(_, r)| r.committed_entries.len())
            .sum()
    }
}

impl MultiRaft {
    /// Construct a `MultiRaft` owning its routing table by value.
    ///
    /// Wraps the table in a fresh `Arc<RwLock<_>>`. Used by tests that do not
    /// need to share the routing handle with a `ClusterState`. Production
    /// construction sites use [`MultiRaft::new_with_shared_routing`] so the
    /// data plane and Raft state machine read/write the SAME table.
    pub fn new(node_id: u64, routing: RoutingTable, data_dir: PathBuf) -> Self {
        Self::new_with_shared_routing(node_id, Arc::new(RwLock::new(routing)), data_dir)
    }

    /// Construct a `MultiRaft` sharing the given routing handle.
    ///
    /// The passed `Arc<RwLock<RoutingTable>>` MUST be the same handle stored
    /// in `ClusterState.routing` so committed conf-changes converge the
    /// data-plane routing view.
    pub fn new_with_shared_routing(
        node_id: u64,
        routing: Arc<RwLock<RoutingTable>>,
        data_dir: PathBuf,
    ) -> Self {
        Self {
            node_id,
            groups: HashMap::new(),
            leader_board: Default::default(),
            routing,
            election_timeout_min: Duration::from_secs(2),
            election_timeout_max: Duration::from_secs(5),
            heartbeat_interval: Duration::from_millis(50),
            log_compaction_threshold: None,
            data_dir,
            in_flight_snapshots: Arc::new(
                crate::raft_loop::in_flight_snapshots::InFlightSnapshots::default(),
            ),
            apply_gates: Arc::new(crate::raft_loop::apply_gate::GroupApplyGates::new()),
            compaction_ceilings: HashMap::new(),
            metadata_clock: None,
            applied_watchers: None,
            snapshot_requirement: None,
            sequencer_cut_floor_ms: 0,
            drive_signal: Arc::new(tokio::sync::Notify::new()),
            disk_halts: Arc::default(),
        }
    }

    /// The record of this node's fail-stopped disks. The host reads it for
    /// its health surfaces.
    pub fn disk_halts(&self) -> Arc<crate::group_disk::GroupDiskHalts> {
        Arc::clone(&self.disk_halts)
    }

    /// Each mounted group's leadership. A reader holds this handle and reads
    /// it without taking this struct's lock.
    pub fn leader_board(&self) -> super::leader_board::LeaderBoard {
        self.leader_board.clone()
    }

    /// The signal the groups' disks notify when a batch becomes durable.
    pub fn drive_signal(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.drive_signal)
    }

    /// Install the snapshot requirement for data groups, and apply it to
    /// every data group mounted already.
    pub fn set_snapshot_requirement(&mut self, requirement: SnapshotRequirement) {
        let sequencer_first = self.sequencer_first_available();
        for (&group_id, node) in &mut self.groups {
            if is_data_group(group_id) {
                node.set_replica_state(requirement(group_id, sequencer_first));
            }
        }
        self.snapshot_requirement = Some(requirement);
    }

    /// The auto-compaction threshold every group on this node runs with,
    /// `None` when logs are never compacted.
    pub fn log_compaction_threshold(&self) -> Option<u64> {
        self.log_compaction_threshold
    }

    /// The first index the Calvin sequencer log holds here, `1` when this
    /// node hosts no sequencer replica.
    pub(super) fn sequencer_first_available(&self) -> u64 {
        self.groups
            .get(&crate::calvin::SEQUENCER_GROUP_ID)
            .map_or(1, |node| node.first_available_index())
    }

    /// Install the per-group applied watchers. Every group mounted here, now
    /// or later, starts its watcher at the applied index it restored: the
    /// durable applied floor, whose entries applied before the restart and
    /// are never delivered again.
    pub fn set_applied_watchers(&mut self, watchers: Arc<GroupAppliedWatchers>) {
        for (&group_id, node) in &self.groups {
            seed_watcher(&watchers, group_id, node.last_applied());
        }
        self.applied_watchers = Some(watchers);
    }

    /// Configure election timeout range.
    pub fn with_election_timeout(mut self, min: Duration, max: Duration) -> Self {
        self.election_timeout_min = min;
        self.election_timeout_max = max;
        self
    }

    /// Configure heartbeat interval.
    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// The shortest election timeout a group on this node waits before it
    /// campaigns.
    pub fn election_timeout_min(&self) -> Duration {
        self.election_timeout_min
    }

    /// The longest election timeout a group on this node waits before it
    /// campaigns.
    pub fn election_timeout_max(&self) -> Duration {
        self.election_timeout_max
    }

    /// How often a leader on this node sends heartbeats.
    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    /// Configure the auto-compaction threshold for every group created on
    /// this node. `None` disables auto-compaction (the default). See
    /// [`nodedb_raft::node::RaftConfig::log_compaction_threshold`].
    pub fn with_log_compaction_threshold(mut self, threshold: Option<u64>) -> Self {
        self.log_compaction_threshold = threshold;
        self
    }

    /// Initialize a Raft group on this node as a voting member.
    ///
    /// `peers` is the list of other voters in the group (excluding self).
    /// For a learner-start group, use `add_group_as_learner` instead.
    pub fn add_group(&mut self, group_id: u64, peers: Vec<u64>) -> Result<()> {
        self.add_group_inner(group_id, peers, vec![], false)
    }

    /// Initialize a Raft group on this node as a non-voting learner.
    ///
    /// The local node boots in the `Learner` role and will not stand for
    /// election until it is promoted by a `PromoteLearner` conf change.
    ///
    /// `voters` is the full voter set of the group (excluding self).
    /// `learners` is the learner set of the group excluding self — usually
    /// empty unless multiple learners are being admitted in the same round.
    pub fn add_group_as_learner(
        &mut self,
        group_id: u64,
        voters: Vec<u64>,
        learners: Vec<u64>,
    ) -> Result<()> {
        self.add_group_inner(group_id, voters, learners, true)
    }

    /// A ticket for every storage write `group_id` staged so far, or `None`
    /// when all of them are durable or the group is not mounted. A caller
    /// takes it right after the Raft call whose writes a reply depends on,
    /// and awaits it after it releases this struct's lock.
    pub fn durability_ticket(&self, group_id: u64) -> Option<crate::group_disk::DurabilityTicket> {
        self.groups.get(&group_id)?.storage().ticket()
    }

    /// Block until every write each group staged so far is durable. For boot
    /// and tests, off the async threads: a running node waits on a
    /// [`Self::durability_ticket`] instead.
    ///
    /// Fails at the first group whose disk closed or fail-stopped first: its
    /// staged writes never become durable.
    pub fn wait_all_durable_blocking(&self) -> Result<()> {
        for (&group_id, node) in &self.groups {
            if let Some(ticket) = node.storage().ticket()
                && !ticket.wait_blocking()
            {
                return Err(crate::error::ClusterError::Storage {
                    detail: format!(
                        "raft group {group_id} on node {}: wait for staged writes: the disk \
                         closed or fail-stopped first, so they are not durable. Check the \
                         group's disk and restart the node.",
                        self.node_id
                    ),
                });
            }
        }
        Ok(())
    }

    /// Tick all Raft groups. Returns aggregated ready output.
    ///
    /// Any HardState a tick changes (an election term bump + self-vote from
    /// an election timeout) is staged on the group's disk before the
    /// aggregated `Ready` returns. The caller awaits the group's
    /// [`Self::durability_ticket`] before it sends the vote requests that
    /// `Ready` carries, so no vote request leaves for a term that is not
    /// durable. A staging error aborts the tick.
    pub fn tick(&mut self) -> Result<MultiRaftReady> {
        self.collect_ready(true)
    }

    /// Collect the output every group has ready, without advancing any
    /// group's election or heartbeat clock. A leader counts the entries its
    /// disk made durable since the last call, so a commit the disk completed
    /// lands in this Ready.
    pub fn drive(&mut self) -> Result<MultiRaftReady> {
        self.collect_ready(false)
    }

    fn collect_ready(&mut self, advance_clock: bool) -> Result<MultiRaftReady> {
        let mut ready = MultiRaftReady::default();

        for (&group_id, node) in &mut self.groups {
            // A replica whose disk fail-stopped cannot make its log durable.
            // It steps down and hands off, and it stands for no election.
            if node.storage().disk_failed() && node.replica_state().may_lead() {
                node.set_replica_state(nodedb_raft::ReplicaState::AwaitingSnapshot);
            }
            node.on_storage_progress();
            if advance_clock {
                node.tick();
            }
            node.persist_hard_state_if_dirty()?;
            let r = node.take_ready();
            if !r.is_empty() {
                ready.groups.push((group_id, r));
            }
        }

        Ok(ready)
    }

    /// Clone of the shared routing handle.
    ///
    /// Returns an `Arc` clone pointing at the same `RwLock<RoutingTable>` the
    /// data plane reads. Callers that need a `RoutingTable` value take a tight
    /// read guard and clone it out.
    pub fn routing(&self) -> Arc<RwLock<RoutingTable>> {
        self.routing.clone()
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// Clone of the in-flight `InstallSnapshot` tracker.
    ///
    /// The tick loop clones this to mark snapshot transfers active for their
    /// lifetime; `maybe_compact_group` reads it to defer compaction while a
    /// transfer is in flight.
    pub fn in_flight_snapshots(
        &self,
    ) -> Arc<crate::raft_loop::in_flight_snapshots::InFlightSnapshots> {
        self.in_flight_snapshots.clone()
    }

    /// Clone of the per-group apply gates. Every applier of committed entries
    /// and every snapshot install of this node goes through them.
    pub fn apply_gates(&self) -> Arc<crate::raft_loop::apply_gate::GroupApplyGates> {
        self.apply_gates.clone()
    }

    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Whether this node hosts the given Raft group.
    pub fn contains_group(&self, group_id: u64) -> bool {
        self.groups.contains_key(&group_id)
    }

    /// IDs of every Raft group hosted on this node, including groups
    /// that do not own vShards (for example the Calvin sequencer).
    pub fn group_ids(&self) -> Vec<u64> {
        let mut ids: Vec<u64> = self.groups.keys().copied().collect();
        ids.sort_unstable();
        ids
    }

    /// Mutable access to the underlying Raft groups (for testing / bootstrap).
    pub fn groups_mut(&mut self) -> &mut HashMap<u64, RaftNode<StagedLogStorage>> {
        &mut self.groups
    }
}

/// Start `group_id`'s watcher at `restored`, the applied index the group
/// restored from storage. A fresh group restores 0 and seeds nothing.
pub(super) fn seed_watcher(watchers: &GroupAppliedWatchers, group_id: u64, restored: u64) {
    if restored > 0 {
        watchers.bump(group_id, restored);
    }
}

/// Whether `group_id` is a data group: neither the metadata group nor the
/// Calvin sequencer group.
pub(super) fn is_data_group(group_id: u64) -> bool {
    group_id != crate::metadata_group::METADATA_GROUP_ID
        && group_id != crate::calvin::SEQUENCER_GROUP_ID
}

// Re-export LogEntry so callers of `read_committed_entries` can name the type.
pub use nodedb_raft::LogEntry;

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
