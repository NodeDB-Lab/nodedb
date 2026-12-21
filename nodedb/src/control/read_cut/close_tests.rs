use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::read_index::RaftReadGate;
use crate::wal::WalManager;

const GROUP: u64 = 4;

fn test_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("cut.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("shared state")
}

/// A leader that answers read index `index` for every cut.
struct LeaderAt {
    index: u64,
}

#[async_trait]
impl RaftReadGate for LeaderAt {
    async fn confirm_leader(
        &self,
        _group_id: u64,
        _timeout: Duration,
    ) -> Result<u64, ReadIndexRefusal> {
        Ok(self.index)
    }

    fn within_staleness_bound(&self, _: u64, _: Duration, _: u64) -> bool {
        false
    }

    fn holds_leader_lease(&self, _group_id: u64) -> bool {
        false
    }

    fn leader_lease_term(&self, _group_id: u64) -> Option<u64> {
        None
    }
}

/// A follower answers a read at the cut only once it applied through
/// the index the leader took after closing the cut.
#[tokio::test]
async fn a_follower_waits_until_it_applied_the_leaders_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = test_state(&dir);
    assert!(
        state
            .raft_read_gate
            .set(Arc::new(LeaderAt { index: 9 }) as Arc<dyn RaftReadGate>)
            .is_ok()
    );
    let applier = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            state.applied_index_watcher(GROUP).bump(9);
        })
    };
    let started = Instant::now();
    close_group_cuts(
        &state,
        &[GROUP],
        100,
        StatementDeadline::after(Duration::from_secs(5)),
    )
    .await
    .expect("applied through the leader's index");
    assert!(started.elapsed() >= Duration::from_millis(50));
    applier.await.expect("join");
}

#[tokio::test]
async fn a_follower_that_never_applies_fails_at_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = test_state(&dir);
    assert!(
        state
            .raft_read_gate
            .set(Arc::new(LeaderAt { index: 9 }) as Arc<dyn RaftReadGate>)
            .is_ok()
    );
    let closed = close_group_cuts(
        &state,
        &[GROUP],
        100,
        StatementDeadline::after(Duration::from_millis(100)),
    )
    .await;
    assert!(
        matches!(closed, Err(crate::Error::DeadlineExceeded { .. })),
        "{closed:?}"
    );
}

/// The local close waits for a write reserved below the cut, and ends
/// at the deadline while it stays open.
#[tokio::test]
async fn the_local_close_waits_for_a_reserved_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = test_state(&dir);
    let clock = state.wal.ordinal_clock();
    let (ordinal, guard) = state
        .read_cut
        .reservations
        .reserve_with(|| Some(clock.next_ordinal()));
    let cut = ordinal.expect("drawn");
    let held = close_local_cut(
        &state,
        cut,
        StatementDeadline::after(Duration::from_millis(30)),
    )
    .await;
    assert!(
        matches!(held, Err(crate::Error::DeadlineExceeded { .. })),
        "{held:?}"
    );
    drop(guard);
    close_local_cut(
        &state,
        cut,
        StatementDeadline::after(Duration::from_secs(1)),
    )
    .await
    .expect("the write applied");
}
