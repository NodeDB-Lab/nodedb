use super::*;
use crate::control::startup::{StartupPhase, StartupSequencer};
use std::time::Duration;

/// A `SharedState` with no live Data Plane — this test only reads the
/// metadata cache's applied index.
fn test_shared_state() -> Arc<SharedState> {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("raft-ready.wal"))
            .expect("open wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("build shared state")
}

/// A replay that keeps applying entries must not be failed, however long
/// it runs. The stall bound measures lack of progress, not elapsed time.
#[tokio::test(flavor = "multi_thread")]
async fn a_replay_that_keeps_making_progress_is_never_failed() {
    let shared = test_shared_state();
    let (sequencer, _gate) = StartupSequencer::new();
    let raft_gate = sequencer.register_gate(StartupPhase::RaftMetadataReplay, "raft");
    let (ready_tx, mut ready_rx) = tokio::sync::watch::channel(false);

    // Advance the applied index for well past the stall bound, then
    // signal ready. A wall-clock bound would have failed this boot.
    let cache = Arc::clone(&shared.metadata_cache);
    let ticker = tokio::spawn(async move {
        for index in 1..=20u64 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cache
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .advance_applied_index(index);
        }
        let _ = ready_tx.send(true);
    });

    let result = wait_for_raft_ready(
        &shared,
        &mut ready_rx,
        &raft_gate,
        RaftReadyTimeout(Duration::from_millis(100)),
        Duration::from_millis(10),
    )
    .await;
    ticker.await.expect("progress ticker");
    assert!(
        result.is_ok(),
        "a progressing replay must be allowed to finish: {result:?}"
    );
}

/// A group applying nothing fails once the stall bound elapses.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_that_applies_nothing_fails_after_the_stall_bound() {
    let shared = test_shared_state();
    let (sequencer, _gate) = StartupSequencer::new();
    let raft_gate = sequencer.register_gate(StartupPhase::RaftMetadataReplay, "raft");
    let (_ready_tx, mut ready_rx) = tokio::sync::watch::channel(false);

    let err = wait_for_raft_ready(
        &shared,
        &mut ready_rx,
        &raft_gate,
        RaftReadyTimeout(Duration::from_millis(100)),
        Duration::from_millis(10),
    )
    .await
    .expect_err("a stuck group must fail the boot");
    assert!(
        err.to_string().contains("applied no entry"),
        "the failure must name the stall, not a generic timeout: {err}"
    );
}

/// `await_raft_ready` reports the bound its caller passes, not a default.
///
/// This pins the argument into the metadata gate only. It does not cover
/// the `await_cluster_ready` call in `main.rs`, where the two bounds arrive
/// as adjacent arguments of different types.
#[tokio::test(flavor = "multi_thread")]
async fn the_bound_a_caller_passes_is_the_bound_the_failure_reports() {
    let shared = test_shared_state();
    let (_ready_tx, ready_rx) = tokio::sync::watch::channel(false);

    let err = await_raft_ready(
        &shared,
        ready_rx,
        RaftReadyTimeout(Duration::from_millis(50)),
    )
    .await
    .expect_err("a group that applies nothing must fail");
    assert!(
        err.to_string().contains("50ms"),
        "the failure must name the caller's bound, not the shipped default: {err}"
    );
}

/// Active sequencer log replay counts as forward startup progress even while
/// the metadata group's applied index waits (#803).
#[tokio::test(flavor = "multi_thread")]
async fn sequencer_replay_progress_prevents_metadata_stall_failure() {
    let shared = test_shared_state();
    let (sequencer, _gate) = StartupSequencer::new();
    let raft_gate = sequencer.register_gate(StartupPhase::RaftMetadataReplay, "raft");
    let (ready_tx, mut ready_rx) = tokio::sync::watch::channel(false);

    let watcher = shared.applied_index_watcher(nodedb_cluster::calvin::SEQUENCER_GROUP_ID);
    let ticker = tokio::spawn(async move {
        for index in 1..=20u64 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            watcher.bump(index);
        }
        let _ = ready_tx.send(true);
    });

    let result = wait_for_raft_ready(
        &shared,
        &mut ready_rx,
        &raft_gate,
        RaftReadyTimeout(Duration::from_millis(100)),
        Duration::from_millis(10),
    )
    .await;
    ticker.await.expect("sequencer progress ticker");
    assert!(
        result.is_ok(),
        "advancing sequencer applied_index must keep startup alive: {result:?}"
    );
}
