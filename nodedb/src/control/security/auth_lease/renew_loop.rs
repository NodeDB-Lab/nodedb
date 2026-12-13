// SPDX-License-Identifier: BUSL-1.1

//! The holder's renewal loop.
//!
//! Every renewal interval the node computes its confirmed coverage (see
//! [`super::coverage`]) and sends it to the metadata leader. A grant extends
//! the lease from the moment the request left. A withheld or failed renewal
//! extends nothing, so the lease lapses unless a later renewal succeeds.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_cluster::{
    AuthLeaseRenewOutcome, AuthLeaseRenewRequest, AuthLeaseRenewResponse, GroupCoverage, RaftRpc,
};

use crate::control::shutdown::ShutdownReceiver;
use crate::control::state::SharedState;

use super::coverage::confirmed_coverage;
use super::holder::RenewAttempt;
use super::leadership::{metadata_leader, send_to_leader};
use super::timing::LeaseTiming;

/// Renew this node's lease until shutdown.
pub async fn run_renew_loop(
    state: Arc<SharedState>,
    timing: LeaseTiming,
    mut shutdown: ShutdownReceiver,
) {
    let mut confirmed: Vec<GroupCoverage> = Vec::new();
    let renewal_wake = Arc::clone(state.authorization_fence.renewal_wake());
    let mut was_woken = false;
    loop {
        // Shutdown ends a renewal in flight too: a coverage read or a renew
        // RPC holds the node's state until it returns.
        let granted = tokio::select! {
            granted = renew_round(&state, timing, &mut confirmed) => granted,
            _ = shutdown.wait_cancelled() => return,
        };
        // If a wake-triggered round did not grant (coverage error, withheld,
        // or unreachable leader), back off for the full renewal interval
        // without re-entering on a concurrent wake so it cannot spin tightly.
        if was_woken && !granted {
            tokio::select! {
                _ = tokio::time::sleep(timing.renew_every) => {
                    was_woken = false;
                }
                _ = shutdown.wait_cancelled() => return,
            }
        } else {
            tokio::select! {
                _ = tokio::time::sleep(timing.renew_every) => {
                    was_woken = false;
                }
                _ = renewal_wake.notified() => {
                    was_woken = true;
                }
                _ = shutdown.wait_cancelled() => return,
            }
        }
    }
}

/// Compute this node's confirmed coverage and renew the lease with it.
/// Returns `true` when the round installed a granted lease.
async fn renew_round(
    state: &SharedState,
    timing: LeaseTiming,
    confirmed: &mut Vec<GroupCoverage>,
) -> bool {
    match confirmed_coverage(state, confirmed, timing.renew_every).await {
        Ok(coverage) => {
            *confirmed = coverage;
            renew_once(state, timing, confirmed).await
        }
        Err(error) => {
            tracing::warn!(%error, "authorization lease: coverage could not be computed");
            record(
                state,
                RenewAttempt::CoverageFailed {
                    error: error.to_string(),
                },
            );
            false
        }
    }
}

/// Record how this round ended, so a refusal to plan can name it.
fn record(state: &SharedState, attempt: RenewAttempt) {
    state.authorization_fence.holder().record_attempt(attempt);
}

/// Send one renewal and install a granted lease. Returns `true` when granted.
async fn renew_once(state: &SharedState, timing: LeaseTiming, coverage: &[GroupCoverage]) -> bool {
    let Some((leader_id, _)) = metadata_leader(state).filter(|(leader, _)| *leader != 0) else {
        record(state, RenewAttempt::NoLeader);
        return false;
    };
    let request = AuthLeaseRenewRequest {
        node_id: state.node_id,
        coverage: coverage.to_vec(),
    };
    let sent_at = Instant::now();
    let response = if leader_id == state.node_id {
        match state.authorization_fence.leader() {
            Some(service) => service.renew_lease(request).await,
            None => {
                record(state, RenewAttempt::NoLeaderService);
                return false;
            }
        }
    } else {
        match send_to_leader(
            state,
            leader_id,
            RaftRpc::AuthLeaseRenewRequest(request),
            timing.rpc_read_timeout(Duration::ZERO),
        )
        .await
        {
            Ok(RaftRpc::AuthLeaseRenewResponse(response)) => response,
            Ok(other) => {
                tracing::warn!(
                    leader_id,
                    "authorization lease: unexpected renewal reply {other:?}"
                );
                record(state, RenewAttempt::UnexpectedReply { leader_id });
                return false;
            }
            Err(error) => {
                tracing::debug!(%error, "authorization lease: renewal not delivered");
                record(
                    state,
                    RenewAttempt::NotDelivered {
                        leader_id,
                        error: error.to_string(),
                    },
                );
                return false;
            }
        }
    };
    install(state, timing, sent_at, leader_id, coverage, response)
}

fn install(
    state: &SharedState,
    timing: LeaseTiming,
    sent_at: Instant,
    leader_id: u64,
    coverage: &[GroupCoverage],
    response: AuthLeaseRenewResponse,
) -> bool {
    match response.outcome {
        AuthLeaseRenewOutcome::Granted { lease_ms } => {
            let granted = Duration::from_millis(lease_ms);
            state
                .authorization_fence
                .holder()
                .install(timing.holder_expiry(sent_at, granted));
            record(state, RenewAttempt::Granted { leader_id });
            true
        }
        AuthLeaseRenewOutcome::Withheld => {
            tracing::debug!("authorization lease: renewal withheld until coverage catches up");
            record(
                state,
                RenewAttempt::Withheld {
                    leader_id,
                    coverage: coverage.to_vec(),
                },
            );
            false
        }
        AuthLeaseRenewOutcome::NotLeader { leader_hint, term } => {
            tracing::debug!(
                ?leader_hint,
                term,
                "authorization lease: renewal reached a non-leader"
            );
            record(
                state,
                RenewAttempt::NotLeader {
                    leader_id,
                    leader_hint,
                },
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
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
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("renew.wal")).expect("wal"));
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
        let timing = LeaseTiming::from_raft(Duration::from_secs(30), Duration::from_secs(10))
            .expect("timing");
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
        let timing = LeaseTiming::from_raft(Duration::from_secs(30), Duration::from_secs(10))
            .expect("timing");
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
}
