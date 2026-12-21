use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::read_index::RaftReadGate;
use crate::wal::WalManager;

const GROUP: u64 = 3;

fn test_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("linearizable.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    SharedState::new(dispatcher, wal).expect("shared state")
}

/// A gate whose quorum rounds never answer.
struct SilentGate;

#[async_trait]
impl RaftReadGate for SilentGate {
    async fn confirm_leader(
        &self,
        _group_id: u64,
        _timeout: Duration,
    ) -> Result<u64, ReadIndexRefusal> {
        std::future::pending().await
    }

    fn within_staleness_bound(
        &self,
        _group_id: u64,
        _max_staleness: Duration,
        _applied: u64,
    ) -> bool {
        false
    }

    fn holds_leader_lease(&self, _group_id: u64) -> bool {
        false
    }

    fn leader_lease_term(&self, _group_id: u64) -> Option<u64> {
        None
    }
}

/// A lagging apply delays the read: the wait follows the statement
/// deadline, not a short fixed bound.
#[tokio::test]
async fn the_apply_wait_follows_the_statement_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = test_state(&dir);
    let applier = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            state.applied_index_watcher(GROUP).bump(9);
        })
    };
    let deadline = StatementDeadline::after(Duration::from_secs(5));
    let waited = wait_applied_through(&state, GROUP, 9, deadline).await;
    applier.await.expect("join applier");
    waited.expect("the read waits out the lag inside the statement deadline");
}

/// An apply that never reaches the read index is refused at the
/// statement deadline.
#[tokio::test]
async fn an_apply_that_never_arrives_is_refused_at_the_deadline() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = test_state(&dir);
    let started = Instant::now();
    let budget = Duration::from_millis(300);
    let waited = wait_applied_through(&state, GROUP, 9, StatementDeadline::after(budget)).await;
    assert!(
        matches!(waited, Err(crate::Error::LinearizableReadRefused { .. })),
        "{waited:?}"
    );
    assert!(started.elapsed() >= budget);
}

/// A read index no quorum confirms is refused at the transport RPC
/// timeout, long before a 30 s statement deadline.
#[tokio::test]
async fn a_read_index_with_no_quorum_is_refused_at_the_rpc_bound() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = test_state(&dir);
    Arc::get_mut(&mut state)
        .expect("sole owner of fresh state")
        .tuning
        .cluster_transport
        .rpc_timeout_secs = 1;
    assert!(
        state
            .raft_read_gate
            .set(Arc::new(SilentGate) as Arc<dyn RaftReadGate>)
            .is_ok()
    );
    let started = Instant::now();
    let deadline = StatementDeadline::after(Duration::from_secs(30));
    let read = confirm_linearizable_read(&state, &[GROUP], deadline).await;
    let waited = started.elapsed();
    assert!(
        matches!(read, Err(crate::Error::LinearizableReadRefused { .. })),
        "{read:?}"
    );
    assert!(waited >= Duration::from_secs(1), "{waited:?}");
    assert!(waited < Duration::from_secs(10), "{waited:?}");
}
