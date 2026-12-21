use std::time::Duration;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn timing() -> super::super::LeaseTiming {
    super::super::LeaseTiming::from_raft(Duration::from_millis(150), Duration::from_millis(50))
        .expect("timing")
}

#[test]
fn a_leader_attempt_waits_at_least_one_renewal() {
    let timing = timing();
    assert_eq!(barrier_wait(Duration::ZERO, &timing), timing.renew_every);
    assert_eq!(
        barrier_wait(Duration::from_millis(1), &timing),
        timing.renew_every
    );
    assert_eq!(
        barrier_wait(Duration::from_secs(3), &timing),
        Duration::from_secs(3)
    );
}

/// A barrier entered after its deadline makes one attempt, then names
/// the late start and the statement's whole budget.
#[tokio::test]
async fn a_barrier_entered_late_reports_the_statement_budget() {
    let directory = tempfile::tempdir().expect("barrier test directory");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&directory.path().join("barrier.wal"))
            .expect("open barrier test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(2, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct barrier state");
    assert!(state.authorization_fence.install_timing(timing()));
    let budget = state.tuning.network.default_deadline_secs * 1000;
    let deadline = BarrierDeadline {
        at: std::time::Instant::now(),
        budget: std::time::Duration::from_millis(budget),
    };

    let error = authorization_barrier(&state, Vec::new(), deadline)
        .await
        .expect_err("no leader releases the barrier");
    let message = error.to_string();
    assert!(
        message.contains("before the barrier started")
            && message.contains(&format!("statement budget {budget} ms")),
        "{message}"
    );
}
