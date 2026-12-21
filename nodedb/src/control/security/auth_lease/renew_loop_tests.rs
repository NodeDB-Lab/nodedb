use std::sync::Mutex;

use async_trait::async_trait;
use nodedb_cluster::multi_raft::MultiRaft;
use nodedb_cluster::routing::RoutingTable;
use nodedb_cluster::{AuthBarrierOutcome, AuthBarrierRequest, METADATA_GROUP_ID};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::read_index::{RaftReadGate, ReadIndexRefusal};
use crate::control::security::auth_lease::LeaderLeaseService;
use crate::wal::WalManager;

struct LeaderAtWatcher(Arc<SharedState>);

#[async_trait]
impl RaftReadGate for LeaderAtWatcher {
    async fn confirm_leader(
        &self,
        group_id: u64,
        _timeout: Duration,
    ) -> Result<u64, ReadIndexRefusal> {
        Ok(self.0.applied_index_watcher(group_id).current())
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

fn setup_leader_state(
    timing: LeaseTiming,
) -> (
    Arc<SharedState>,
    Arc<LeaderLeaseService>,
    tempfile::TempDir,
    u64,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("renew.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    Arc::get_mut(&mut state).expect("sole ref").node_id = 1;

    let rt = RoutingTable::uniform(1, &[1], 1);
    let mut mr = MultiRaft::new(1, rt, dir.path().join("raft"));
    mr.add_group(METADATA_GROUP_ID, vec![])
        .expect("add metadata group");
    mr.elect_sole_voter_groups_now();
    mr.tick().expect("tick to elect sole voter");
    assert!(mr.is_group_leader(METADATA_GROUP_ID));
    let term = mr
        .group_status(METADATA_GROUP_ID)
        .expect("metadata status")
        .term;
    state
        .multi_raft
        .set(Arc::new(Mutex::new(mr)))
        .ok()
        .expect("install multi_raft");
    state
        .raft_read_gate
        .set(Arc::new(LeaderAtWatcher(Arc::clone(&state))) as Arc<dyn RaftReadGate>)
        .ok()
        .expect("install read gate");

    assert!(state.authorization_fence.install_timing(timing));
    let service = Arc::new(LeaderLeaseService::new(Arc::downgrade(&state), timing));
    assert!(
        state
            .authorization_fence
            .install_leader(Arc::clone(&service))
    );
    // Past the earlier-leader lease window so barriers release as soon as
    // the sole-voter leader renews.
    service.edit_table(
        term,
        Instant::now() - timing.lease - Duration::from_secs(1),
        |_| {},
    );
    (state, service, dir, term)
}

/// `hold_barrier` wakes `run_renew_loop` immediately via `renewal_wake`,
/// releasing the barrier well before a long `renew_every` interval elapses.
#[tokio::test]
async fn hold_barrier_wakes_renew_loop_before_renew_every() {
    let timing =
        LeaseTiming::from_raft(Duration::from_secs(30), Duration::from_secs(10)).expect("timing");
    let (state, service, _dir, _term) = setup_leader_state(timing);

    state.applied_index_watcher(METADATA_GROUP_ID).bump(5);
    let mut rounds = state.authorization_fence.holder().subscribe_rounds();
    let loop_handle = tokio::spawn(run_renew_loop(
        Arc::clone(&state),
        timing,
        state.shutdown.subscribe(),
    ));
    tokio::time::timeout(Duration::from_secs(1), rounds.changed())
        .await
        .expect("initial round did not complete")
        .expect("rounds sender alive");
    assert!(matches!(
        state.authorization_fence.holder().last_attempt(),
        RenewAttempt::Granted { leader_id: 1 }
    ));

    // Simulate a committed DDL at index 6 while `run_renew_loop` sleeps
    // for 10s. `hold_barrier` must wake it and release in milliseconds.
    state.applied_index_watcher(METADATA_GROUP_ID).bump(6);
    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(1),
        service.hold_barrier(AuthBarrierRequest {
            targets: vec![GroupCoverage {
                group_id: METADATA_GROUP_ID,
                through: 6,
            }],
            timeout_ms: 5_000,
        }),
    )
    .await
    .expect("hold_barrier must wake renew loop well before 10s renew_every");
    assert_eq!(response.outcome, AuthBarrierOutcome::Released);
    assert!(started.elapsed() < Duration::from_secs(1));

    state.shutdown.signal();
    tokio::time::timeout(Duration::from_secs(1), loop_handle)
        .await
        .expect("renew loop exits on shutdown")
        .expect("renew loop join");
}

/// When a woken renewal round is withheld, `run_renew_loop` backs off for
/// `renew_every` instead of spinning on repeated `renewal_wake` permits.
#[tokio::test]
async fn woken_withheld_round_backs_off_without_spinning() {
    let timing =
        LeaseTiming::from_raft(Duration::from_secs(30), Duration::from_secs(10)).expect("timing");
    let (state, _service, _dir, term) = setup_leader_state(timing);

    state.applied_index_watcher(METADATA_GROUP_ID).bump(5);
    let mut rounds = state.authorization_fence.holder().subscribe_rounds();
    let loop_handle = tokio::spawn(run_renew_loop(
        Arc::clone(&state),
        timing,
        state.shutdown.subscribe(),
    ));
    tokio::time::timeout(Duration::from_secs(1), rounds.changed())
        .await
        .expect("initial round did not complete")
        .expect("rounds sender alive");

    // Raise a floor above current applied index (5 < 99) so the woken
    // renewal is withheld, then send two wakes. Only one woken attempt
    // should run before backing off.
    let service = state.authorization_fence.leader().expect("leader");
    service.edit_table(term, Instant::now(), |table| {
        table.raise_floors(&[GroupCoverage {
            group_id: METADATA_GROUP_ID,
            through: 99,
        }]);
    });
    let wake = state.authorization_fence.renewal_wake();
    wake.notify_one();
    tokio::time::timeout(Duration::from_secs(1), rounds.changed())
        .await
        .expect("woken withheld round runs once")
        .expect("rounds sender alive");
    let after_first_wake = *rounds.borrow();
    assert!(matches!(
        state.authorization_fence.holder().last_attempt(),
        RenewAttempt::Withheld { leader_id: 1, .. }
    ));

    wake.notify_one();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        *rounds.borrow(),
        after_first_wake,
        "must back off after a withheld woken round instead of spinning"
    );

    state.shutdown.signal();
    tokio::time::timeout(Duration::from_secs(1), loop_handle)
        .await
        .expect("renew loop exits on shutdown")
        .expect("renew loop join");
}
