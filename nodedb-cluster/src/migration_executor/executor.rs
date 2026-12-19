// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashSet;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tracing::info;
use uuid::Uuid;

use crate::catalog::ClusterCatalog;
use crate::decommission::MetadataProposer;
use crate::error::{ClusterError, MigrationRecoveryError, Result};
use crate::ghost::GhostTable;
use crate::metadata_group::MetadataEntry as Entry;
use crate::metadata_group::migration_state::{
    MigrationCheckpointPayload, MigrationId, MigrationPhaseTag, SharedMigrationStateTable,
};
use crate::migration::{MigrationPhase, MigrationState};
use crate::multi_raft::MultiRaft;
use crate::routing::RoutingTable;
use crate::topology::ClusterTopology;
use crate::transport::NexarTransport;

/// Configuration for a vShard migration.
#[derive(Debug, Clone)]
pub struct MigrationRequest {
    pub vshard_id: u32,
    pub source_node: u64,
    pub target_node: u64,
    /// Maximum allowed write pause during Phase 3 (microseconds).
    pub write_pause_budget_us: u64,
}

impl Default for MigrationRequest {
    fn default() -> Self {
        Self {
            vshard_id: 0,
            source_node: 0,
            target_node: 0,
            write_pause_budget_us: 500_000,
        }
    }
}

/// Result of a completed migration.
#[derive(Debug)]
pub struct MigrationResult {
    pub vshard_id: u32,
    pub source_node: u64,
    pub target_node: u64,
    pub phase: MigrationPhase,
    pub elapsed: Option<Duration>,
    pub migration_id: MigrationId,
}

/// Executes a vShard migration through the 3-phase protocol.
pub struct MigrationExecutor {
    pub(super) multi_raft: Arc<Mutex<MultiRaft>>,
    pub(super) routing: Arc<RwLock<RoutingTable>>,
    pub(super) topology: Arc<RwLock<ClusterTopology>>,
    pub(super) transport: Arc<NexarTransport>,
    pub(super) ghost_table: Arc<Mutex<GhostTable>>,
    pub(super) catalog: Option<Arc<ClusterCatalog>>,
    pub(super) metadata_proposer: Option<Arc<dyn MetadataProposer>>,
    pub(super) migration_state: Option<SharedMigrationStateTable>,
    /// Where each migration this executor runs reports its state.
    pub(super) tracker: Arc<super::MigrationTracker>,
    /// vShards currently executing or resuming a migration in this process.
    in_flight_vshards: Mutex<HashSet<u32>>,
}

/// Releases an in-flight vShard reservation when a migration finishes, errors,
/// or is cancelled. Holds only a `&Mutex` (not a `MutexGuard`) so futures remain `Send`.
struct InFlightVshardGuard<'a> {
    vshard_id: u32,
    in_flight: &'a Mutex<HashSet<u32>>,
}

impl Drop for InFlightVshardGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
        guard.remove(&self.vshard_id);
    }
}

impl MigrationExecutor {
    pub fn new(
        multi_raft: Arc<Mutex<MultiRaft>>,
        routing: Arc<RwLock<RoutingTable>>,
        topology: Arc<RwLock<ClusterTopology>>,
        transport: Arc<NexarTransport>,
    ) -> Self {
        Self {
            multi_raft,
            routing,
            topology,
            transport,
            ghost_table: Arc::new(Mutex::new(GhostTable::new())),
            catalog: None,
            metadata_proposer: None,
            migration_state: None,
            tracker: Arc::new(super::MigrationTracker::new()),
            in_flight_vshards: Mutex::new(HashSet::new()),
        }
    }

    /// Report every migration's state to `tracker`, which `SHOW MIGRATIONS`
    /// and the status route read.
    pub fn with_tracker(mut self, tracker: Arc<super::MigrationTracker>) -> Self {
        self.tracker = tracker;
        self
    }

    pub fn with_metadata_proposer(mut self, proposer: Arc<dyn MetadataProposer>) -> Self {
        self.metadata_proposer = Some(proposer);
        self
    }

    pub fn with_catalog(mut self, catalog: Arc<ClusterCatalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    pub fn with_migration_state(mut self, state: SharedMigrationStateTable) -> Self {
        self.migration_state = Some(state);
        self
    }

    pub fn ghost_table(&self) -> &Arc<Mutex<GhostTable>> {
        &self.ghost_table
    }

    fn acquire_in_flight(&self, vshard_id: u32) -> Result<InFlightVshardGuard<'_>> {
        let mut guard = self
            .in_flight_vshards
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !guard.insert(vshard_id) {
            return Err(ClusterError::MigrationInProgress { vshard_id });
        }
        Ok(InFlightVshardGuard {
            vshard_id,
            in_flight: &self.in_flight_vshards,
        })
    }

    fn resolve_source_group(&self, vshard_id: u32) -> Result<u64> {
        let routing = self.routing.read().unwrap_or_else(|p| p.into_inner());
        routing.group_for_vshard(vshard_id)
    }

    fn plan_migration(&self, req: &MigrationRequest) -> Result<(MigrationId, MigrationPhaseTag)> {
        let Some(state_table) = &self.migration_state else {
            return Ok((Uuid::new_v4(), MigrationPhaseTag::AddLearner));
        };
        let guard = state_table.lock().unwrap_or_else(|p| p.into_inner());
        for row in guard.all_checkpoints() {
            if let Some(id) = row.migration_uuid()
                && row.payload.vshard_id() == req.vshard_id
                && row.payload.phase_tag() != MigrationPhaseTag::Complete
            {
                if row
                    .payload
                    .target_node()
                    .is_some_and(|target| target != req.target_node)
                {
                    return Err(ClusterError::MigrationInProgress {
                        vshard_id: req.vshard_id,
                    });
                }
                return Ok((id, row.payload.phase_tag()));
            }
        }
        Ok((Uuid::new_v4(), MigrationPhaseTag::AddLearner))
    }

    fn lookup_resume_phase(
        &self,
        migration_id: MigrationId,
        req: &MigrationRequest,
    ) -> Result<MigrationPhaseTag> {
        let Some(state_table) = &self.migration_state else {
            return Err(ClusterError::MigrationRecovery(
                MigrationRecoveryError::Storage {
                    detail: format!(
                        "cannot resume migration {migration_id}: migration_state is not configured"
                    ),
                },
            ));
        };
        let guard = state_table.lock().unwrap_or_else(|p| p.into_inner());
        let row = guard.get(&migration_id).ok_or_else(|| {
            ClusterError::MigrationRecovery(MigrationRecoveryError::Storage {
                detail: format!("migration {migration_id} not found in migration_state"),
            })
        })?;
        if row.payload.vshard_id() != req.vshard_id {
            return Err(ClusterError::MigrationRecovery(
                MigrationRecoveryError::Storage {
                    detail: format!(
                        "migration {migration_id} targets vshard {}, not {}",
                        row.payload.vshard_id(),
                        req.vshard_id
                    ),
                },
            ));
        }
        if row
            .payload
            .target_node()
            .is_some_and(|target| target != req.target_node)
        {
            return Err(ClusterError::MigrationRecovery(
                MigrationRecoveryError::Storage {
                    detail: format!(
                        "migration {migration_id} targets node {:?}, not {}",
                        row.payload.target_node(),
                        req.target_node
                    ),
                },
            ));
        }
        Ok(row.payload.phase_tag())
    }

    pub async fn execute(&self, req: MigrationRequest) -> Result<MigrationResult> {
        let source_group = self.resolve_source_group(req.vshard_id)?;
        let _in_flight = self.acquire_in_flight(req.vshard_id)?;
        let (migration_id, start_phase) = self.plan_migration(&req)?;
        self.run_migration(source_group, &req, migration_id, start_phase)
            .await
    }

    /// Resume a persisted migration from its last recorded checkpoint phase.
    ///
    /// Open API: recovery reports `RecoveryDecision::Resumed` with the
    /// migration id only. A later phase's checkpoint holds no source node and
    /// no write-pause budget, so no caller can build `req` from it yet.
    pub async fn resume(
        &self,
        migration_id: MigrationId,
        req: MigrationRequest,
    ) -> Result<MigrationResult> {
        let source_group = self.resolve_source_group(req.vshard_id)?;
        let _in_flight = self.acquire_in_flight(req.vshard_id)?;
        let start_phase = self.lookup_resume_phase(migration_id, &req)?;
        self.run_migration(source_group, &req, migration_id, start_phase)
            .await
    }

    async fn run_migration(
        &self,
        source_group: u64,
        req: &MigrationRequest,
        migration_id: MigrationId,
        start_phase: MigrationPhaseTag,
    ) -> Result<MigrationResult> {
        let mut state = MigrationState::new(
            req.vshard_id,
            source_group,
            source_group,
            req.source_node,
            req.target_node,
            req.write_pause_budget_us,
        );
        if start_phase != MigrationPhaseTag::AddLearner {
            state.started_at = Some(std::time::Instant::now());
        }

        info!(
            vshard = req.vshard_id,
            source = req.source_node,
            target = req.target_node,
            group = source_group,
            migration_id = %migration_id,
            ?start_phase,
            "starting vShard migration"
        );

        self.tracker.record(migration_id, &state);
        let phases = self
            .run_from_phase(&mut state, source_group, req, migration_id, start_phase)
            .await;
        // The final state, a failure included, stays visible until GC.
        self.tracker.record(migration_id, &state);
        phases?;

        let elapsed = state.elapsed();
        let phase = state.phase().clone();

        info!(
            vshard = req.vshard_id,
            migration_id = %migration_id,
            elapsed_ms = elapsed.map(|d| d.as_millis() as u64).unwrap_or(0),
            "vShard migration completed"
        );

        Ok(MigrationResult {
            vshard_id: req.vshard_id,
            source_node: req.source_node,
            target_node: req.target_node,
            phase,
            elapsed,
            migration_id,
        })
    }

    /// Run migration phases starting from `start_phase`, recording state between phases.
    async fn run_from_phase(
        &self,
        state: &mut MigrationState,
        source_group: u64,
        req: &MigrationRequest,
        migration_id: MigrationId,
        start_phase: MigrationPhaseTag,
    ) -> Result<()> {
        match start_phase {
            MigrationPhaseTag::AddLearner => {
                super::phases::phase1_base_copy(self, state, source_group, req, migration_id)
                    .await?;
                self.tracker.record(migration_id, state);
                super::phases::phase2_wal_catchup(self, state, source_group, req, migration_id)
                    .await?;
                self.tracker.record(migration_id, state);
                super::phases::phase3_cutover(self, state, source_group, req, migration_id).await
            }
            MigrationPhaseTag::CatchUp => {
                super::phases::phase2_wal_catchup(self, state, source_group, req, migration_id)
                    .await?;
                self.tracker.record(migration_id, state);
                super::phases::phase3_cutover(self, state, source_group, req, migration_id).await
            }
            MigrationPhaseTag::PromoteLearner | MigrationPhaseTag::LeadershipTransfer => {
                super::phases::phase3_cutover(self, state, source_group, req, migration_id).await
            }
            MigrationPhaseTag::Cutover => {
                super::phases::finish_cutover(
                    self,
                    state,
                    req,
                    migration_id,
                    std::time::Instant::now(),
                )
                .await
            }
            MigrationPhaseTag::Complete => {
                if let Some(state_table) = &self.migration_state {
                    let mut guard = state_table.lock().unwrap_or_else(|p| p.into_inner());
                    guard.remove(&migration_id)?;
                }
                state.complete(0);
                Ok(())
            }
        }
    }

    pub(super) async fn propose_checkpoint(
        &self,
        migration_id: MigrationId,
        attempt: u32,
        payload: MigrationCheckpointPayload,
    ) -> Result<()> {
        let Some(proposer) = &self.metadata_proposer else {
            return Ok(());
        };

        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;

        let crc32c = payload.crc32c()?;
        let phase = payload.phase_tag();

        let entry = Entry::MigrationCheckpoint {
            migration_id: migration_id.hyphenated().to_string(),
            phase,
            attempt,
            payload,
            crc32c,
            ts_ms,
        };

        proposer.propose_and_wait(entry).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::sync::Notify;

    use crate::metadata_group::RoutingChange;
    use crate::metadata_group::migration_state::{
        MigrationStateTable, PersistedMigrationCheckpoint,
    };

    fn make_executor() -> (MigrationExecutor, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let rt = RoutingTable::uniform(2, &[1], 1);
        let mr = MultiRaft::new(1, rt.clone(), dir.path().to_path_buf());
        let transport = Arc::new(
            NexarTransport::new(
                1,
                "127.0.0.1:0".parse().unwrap(),
                crate::transport::credentials::TransportCredentials::Insecure,
            )
            .unwrap(),
        );
        let executor = MigrationExecutor::new(
            Arc::new(Mutex::new(mr)),
            Arc::new(RwLock::new(rt)),
            Arc::new(RwLock::new(ClusterTopology::new())),
            transport,
        );
        (executor, dir)
    }

    fn temp_migration_state() -> (SharedMigrationStateTable, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("migration_state.redb");
        let db = Arc::new(redb::Database::create(&path).unwrap());
        let txn = db.begin_write().unwrap();
        {
            let _ = txn.open_table(MigrationStateTable::TABLE).unwrap();
        }
        txn.commit().unwrap();
        (crate::metadata_group::migration_state::new_shared(db), dir)
    }

    fn make_checkpoint_row(
        migration_id: MigrationId,
        payload: MigrationCheckpointPayload,
        attempt: u32,
    ) -> PersistedMigrationCheckpoint {
        let crc = payload.crc32c().unwrap();
        PersistedMigrationCheckpoint {
            migration_id: migration_id.hyphenated().to_string(),
            attempt,
            payload,
            crc32c: crc,
            ts_ms: 0,
        }
    }

    struct RecordingProposer {
        entries: Mutex<Vec<Entry>>,
    }

    impl RecordingProposer {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entries: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait::async_trait]
    impl MetadataProposer for RecordingProposer {
        async fn propose_and_wait(&self, entry: Entry) -> Result<u64> {
            self.entries.lock().unwrap().push(entry);
            Ok(1)
        }
    }

    struct BlockingProposer {
        block_first: AtomicBool,
        started: Notify,
        release: Notify,
    }

    impl BlockingProposer {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                block_first: AtomicBool::new(true),
                started: Notify::new(),
                release: Notify::new(),
            })
        }
    }

    #[async_trait::async_trait]
    impl MetadataProposer for BlockingProposer {
        async fn propose_and_wait(&self, _entry: Entry) -> Result<u64> {
            if self.block_first.swap(false, Ordering::SeqCst) {
                self.started.notify_one();
                self.release.notified().await;
            }
            Err(ClusterError::Transport {
                detail: "aborted by test".into(),
            })
        }
    }

    #[test]
    fn migration_request_default() {
        let req = MigrationRequest::default();
        assert_eq!(req.write_pause_budget_us, 500_000);
    }

    #[tokio::test]
    async fn concurrent_execute_same_vshard_rejected() {
        let (base_exec, _dir) = make_executor();
        let proposer = BlockingProposer::new();
        let exec = Arc::new(
            base_exec.with_metadata_proposer(Arc::clone(&proposer) as Arc<dyn MetadataProposer>),
        );

        let req0 = MigrationRequest {
            vshard_id: 0,
            source_node: 1,
            target_node: 2,
            write_pause_budget_us: 500_000,
        };
        let first = tokio::spawn({
            let exec = Arc::clone(&exec);
            let req = req0.clone();
            async move { exec.execute(req).await }
        });
        proposer.started.notified().await;

        let dup_err = exec.execute(req0.clone()).await.unwrap_err();
        assert!(
            matches!(dup_err, ClusterError::MigrationInProgress { vshard_id: 0 }),
            "expected MigrationInProgress for vshard 0, got: {dup_err:?}"
        );

        let other_err = exec
            .execute(MigrationRequest {
                vshard_id: 1,
                ..req0.clone()
            })
            .await
            .unwrap_err();
        assert!(
            !matches!(other_err, ClusterError::MigrationInProgress { .. }),
            "different vshard must not be blocked by vshard 0 lock: {other_err:?}"
        );

        proposer.release.notify_one();
        let first_err = first.await.unwrap().unwrap_err();
        assert!(!matches!(
            first_err,
            ClusterError::MigrationInProgress { .. }
        ));

        let after_err = exec.execute(req0.clone()).await.unwrap_err();
        assert!(
            !matches!(after_err, ClusterError::MigrationInProgress { .. }),
            "RAII guard must release vshard 0 on error: {after_err:?}"
        );

        let (state_table, _state_dir) = temp_migration_state();
        let id = Uuid::new_v4();
        state_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                id,
                MigrationCheckpointPayload::PromoteLearner {
                    vshard_id: 0,
                    target_node: 2,
                    source_group: 1,
                },
                2,
            ))
            .unwrap();
        let (base_exec2, _dir2) = make_executor();
        let proposer2 = BlockingProposer::new();
        let exec2 = Arc::new(
            base_exec2
                .with_migration_state(Arc::clone(&state_table))
                .with_metadata_proposer(Arc::clone(&proposer2) as Arc<dyn MetadataProposer>),
        );
        let first2 = tokio::spawn({
            let exec2 = Arc::clone(&exec2);
            let req = req0.clone();
            async move { exec2.execute(req).await }
        });
        proposer2.started.notified().await;

        let dup_err2 = exec2.execute(req0.clone()).await.unwrap_err();
        assert!(
            matches!(dup_err2, ClusterError::MigrationInProgress { vshard_id: 0 }),
            "expected MigrationInProgress with migration_state present: {dup_err2:?}"
        );
        proposer2.release.notify_one();
        let _ = first2.await.unwrap();
        assert!(exec2.in_flight_vshards.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn execute_rejects_conflicting_target_when_unfinished_row_exists() {
        let (base_exec, _dir) = make_executor();
        let (state_table, _state_dir) = temp_migration_state();
        let id = Uuid::new_v4();
        state_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                id,
                MigrationCheckpointPayload::AddLearner {
                    vshard_id: 0,
                    source_node: 1,
                    target_node: 2,
                    source_group: 1,
                    write_pause_budget_us: 500_000,
                    started_at_hlc: nodedb_types::Hlc::default(),
                },
                0,
            ))
            .unwrap();

        let exec = base_exec.with_migration_state(state_table);
        let err = exec
            .execute(MigrationRequest {
                vshard_id: 0,
                source_node: 1,
                target_node: 3,
                write_pause_budget_us: 500_000,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClusterError::MigrationInProgress { vshard_id: 0 }),
            "expected MigrationInProgress for conflicting target, got: {err:?}"
        );
        assert!(exec.in_flight_vshards.lock().unwrap().is_empty());

        let catchup_id = Uuid::new_v4();
        let (catchup_exec, _catchup_dir) = make_executor();
        let (catchup_table, _catchup_state_dir) = temp_migration_state();
        catchup_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                catchup_id,
                MigrationCheckpointPayload::CatchUp {
                    vshard_id: 0,
                    target_node: 2,
                    learner_log_index_at_add: 10,
                },
                1,
            ))
            .unwrap();
        let catchup_exec = catchup_exec.with_migration_state(catchup_table);
        let conflict_req = MigrationRequest {
            vshard_id: 0,
            source_node: 1,
            target_node: 3,
            write_pause_budget_us: 500_000,
        };
        let exec_err = catchup_exec
            .execute(conflict_req.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(exec_err, ClusterError::MigrationInProgress { vshard_id: 0 }),
            "expected MigrationInProgress during CatchUp conflict, got: {exec_err:?}"
        );
        let resume_err = catchup_exec
            .resume(catchup_id, conflict_req)
            .await
            .unwrap_err();
        assert!(
            matches!(resume_err, ClusterError::MigrationRecovery(_)),
            "expected MigrationRecovery error on CatchUp target mismatch, got: {resume_err:?}"
        );
    }

    #[tokio::test]
    async fn execute_and_resume_continue_from_promote_learner_and_cutover() {
        let (base_exec, _dir) = make_executor();
        let (state_table, _state_dir) = temp_migration_state();
        let proposer = RecordingProposer::new();
        let exec = base_exec
            .with_migration_state(Arc::clone(&state_table))
            .with_metadata_proposer(Arc::clone(&proposer) as Arc<dyn MetadataProposer>);

        let req = MigrationRequest {
            vshard_id: 0,
            source_node: 1,
            target_node: 2,
            write_pause_budget_us: 500_000,
        };

        let id1 = Uuid::new_v4();
        state_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                id1,
                MigrationCheckpointPayload::PromoteLearner {
                    vshard_id: 0,
                    target_node: 2,
                    source_group: 1,
                },
                2,
            ))
            .unwrap();
        let res1 = exec.execute(req.clone()).await.unwrap();
        assert_eq!(res1.migration_id, id1);
        assert!(res1.elapsed.is_some());
        assert!(matches!(res1.phase, MigrationPhase::Completed { .. }));
        assert!(state_table.lock().unwrap().get(&id1).is_none());
        {
            let mut entries = proposer.entries.lock().unwrap();
            assert_eq!(entries.len(), 4);
            assert!(matches!(
                entries[0],
                Entry::MigrationCheckpoint {
                    phase: MigrationPhaseTag::LeadershipTransfer,
                    ..
                }
            ));
            assert!(matches!(
                entries[1],
                Entry::RoutingChange(RoutingChange::LeadershipTransfer {
                    group_id: 1,
                    new_leader_node_id: 2,
                })
            ));
            assert!(matches!(
                entries[2],
                Entry::MigrationCheckpoint {
                    phase: MigrationPhaseTag::Cutover,
                    ..
                }
            ));
            assert!(matches!(
                entries[3],
                Entry::MigrationCheckpoint {
                    phase: MigrationPhaseTag::Complete,
                    ..
                }
            ));
            entries.clear();
        }

        let id2 = Uuid::new_v4();
        state_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                id2,
                MigrationCheckpointPayload::PromoteLearner {
                    vshard_id: 0,
                    target_node: 2,
                    source_group: 1,
                },
                2,
            ))
            .unwrap();
        let res2 = exec.resume(id2, req.clone()).await.unwrap();
        assert_eq!(res2.migration_id, id2);
        assert!(state_table.lock().unwrap().get(&id2).is_none());
        assert_eq!(proposer.entries.lock().unwrap().len(), 4);
        proposer.entries.lock().unwrap().clear();

        let id3 = Uuid::new_v4();
        state_table
            .lock()
            .unwrap()
            .upsert(make_checkpoint_row(
                id3,
                MigrationCheckpointPayload::Cutover {
                    vshard_id: 0,
                    new_leader_node_id: 2,
                    source_group: 1,
                },
                4,
            ))
            .unwrap();
        let res3 = exec.resume(id3, req).await.unwrap();
        assert_eq!(res3.migration_id, id3);
        assert!(matches!(res3.phase, MigrationPhase::Completed { .. }));
        assert!(exec.ghost_table().lock().unwrap().get("vshard-0").is_some());
        assert!(state_table.lock().unwrap().get(&id3).is_none());
        let entries = proposer.entries.lock().unwrap();
        assert_eq!(entries.len(), 1);
        assert!(matches!(
            entries[0],
            Entry::MigrationCheckpoint {
                phase: MigrationPhaseTag::Complete,
                ..
            }
        ));
    }
}
