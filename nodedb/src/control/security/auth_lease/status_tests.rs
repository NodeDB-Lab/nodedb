use std::sync::{Arc, Weak};

use nodedb_cluster::GroupCoverage;

use super::*;
use crate::control::security::auth_lease::table::RenewDecision;
use crate::control::security::auth_lease::{LeaderLeaseService, LeaseTiming};
use crate::control::security::permission_tree::SourceIndex;

const NODE: u64 = 1;
const TERM: u64 = 3;

fn timing() -> LeaseTiming {
    LeaseTiming::from_raft(Duration::from_millis(1000), Duration::from_millis(100)).expect("timing")
}

fn fence() -> AuthorizationFence {
    AuthorizationFence::new(Arc::new(SourceIndex::default()))
}

/// A fence whose leader service granted this node's lease at `granted_at`
/// in `TERM`, pinned when `sole_voter` holds, as one renewal round does.
fn fence_granted_at(granted_at: Instant, sole_voter: bool) -> AuthorizationFence {
    let fence = fence();
    let timing = timing();
    assert!(fence.install_timing(timing));
    let service = Arc::new(LeaderLeaseService::new(Weak::new(), timing));
    let coverage = [GroupCoverage {
        group_id: 0,
        through: 10,
    }];
    service.edit_table(TERM, granted_at, |table| {
        table.load_floors(&coverage);
        table.observe_sole_voter(sole_voter);
        assert_eq!(
            table.renew(NODE, &coverage, granted_at, timing.lease),
            RenewDecision::Granted
        );
        if sole_voter {
            table.pin(NODE);
        }
    });
    assert!(fence.install_leader(service));
    fence
        .holder()
        .install(timing.holder_expiry(granted_at, timing.lease));
    fence
}

#[test]
fn a_node_without_timing_needs_no_lease() {
    let fence = fence();
    let status = lease_status_of(&fence, || None, NODE, Instant::now());
    assert_eq!(status, LeaseStatus::NotRequired);
    let mut out = String::new();
    render_status(status, &mut out);
    assert!(out.is_empty());
}

#[test]
fn a_lapsed_lease_is_invalid_and_reports_zero() {
    let fence = fence();
    assert!(fence.install_timing(timing()));
    let now = Instant::now();
    assert_eq!(
        lease_status_of(&fence, || None, NODE, now),
        LeaseStatus::Invalid { expired_for: None }
    );

    fence.holder().install(now + Duration::from_secs(2));
    let status = lease_status_of(&fence, || None, NODE, now);
    assert_eq!(
        status,
        LeaseStatus::Valid {
            remaining: Duration::from_secs(2)
        }
    );
    let mut out = String::new();
    render_status(status, &mut out);
    assert!(out.contains("nodedb_authorization_lease_valid 1"));

    let later = now + Duration::from_secs(3);
    let status = lease_status_of(&fence, || None, NODE, later);
    assert_eq!(
        status,
        LeaseStatus::Invalid {
            expired_for: Some(Duration::from_secs(1))
        }
    );
    assert!(!status.admits_planning());
}

/// The renewal task of a sole-voter node is starved for a whole lease
/// duration. Its bounded lease lapses, yet the node still plans: its
/// lease is pinned, and every barrier waits for its coverage.
#[test]
fn a_starved_renewal_on_a_sole_voter_keeps_planning() {
    let granted_at = Instant::now();
    let fence = fence_granted_at(granted_at, true);
    let starved = granted_at + timing().lease;
    assert!(
        !fence.holder().is_valid_at(starved),
        "the bounded lease lapsed"
    );

    let status = lease_status_of(&fence, || Some(TERM), NODE, starved);
    assert_eq!(status, LeaseStatus::SoleVoter);
    assert!(status.admits_planning());
    let mut out = String::new();
    render_status(status, &mut out);
    assert!(out.contains("nodedb_authorization_lease_valid 1"));
    assert!(out.contains("nodedb_authorization_lease_remaining_seconds +Inf"));
}

/// A cluster node whose renewal lapses cannot confirm it holds the latest
/// authorization state. It refuses, whatever its table once recorded.
#[test]
fn a_node_with_a_peer_voter_refuses_once_its_lease_lapses() {
    let granted_at = Instant::now();
    let starved = granted_at + timing().lease;

    // A lease granted while a peer voter existed was never pinned.
    let fence = fence_granted_at(granted_at, false);
    let status = lease_status_of(&fence, || None, NODE, starved);
    assert!(matches!(status, LeaseStatus::Invalid { .. }));
    assert!(!status.admits_planning());

    // A pinned lease stops counting the moment a peer voter joins.
    let fence = fence_granted_at(granted_at, true);
    let status = lease_status_of(&fence, || None, NODE, starved);
    assert!(!status.admits_planning());
}

/// A barrier that runs once a peer voter joined removes the pin. The node
/// then refuses even after it is the only voter again, until a new grant.
#[test]
fn a_pin_removed_by_a_barrier_stays_removed() {
    let granted_at = Instant::now();
    let fence = fence_granted_at(granted_at, true);
    let starved = granted_at + timing().lease;
    fence
        .leader()
        .expect("leader service")
        .edit_table(TERM, starved, |table| table.observe_sole_voter(false));
    let status = lease_status_of(&fence, || Some(TERM), NODE, starved);
    assert!(!status.admits_planning());
}

/// A lease that lapsed while a round ran long admits planning as soon as
/// that round grants it, well before the wait's bound.
#[tokio::test]
async fn a_lapsed_lease_admits_once_the_next_round_grants() {
    let fence = Arc::new(fence());
    assert!(fence.install_timing(timing()));
    let within = Duration::from_secs(10);
    let renewer = Arc::clone(&fence);
    let round = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        renewer
            .holder()
            .install(Instant::now() + Duration::from_secs(5));
        renewer.holder().record_attempt(
            crate::control::security::auth_lease::RenewAttempt::Granted { leader_id: NODE },
        );
    });

    let started = Instant::now();
    assert!(admitted_within(&fence, || None, NODE, within).await);
    assert!(started.elapsed() < within / 2, "woken by the round");
    round.await.expect("round");
}

/// Without a granting round the wait ends at the grace and refuses.
#[tokio::test]
async fn a_lapsed_lease_refuses_after_the_grace() {
    let fence = fence();
    assert!(fence.install_timing(timing()));
    let grace = Duration::from_millis(50);
    fence
        .holder()
        .record_attempt(crate::control::security::auth_lease::RenewAttempt::NoLeader);

    let started = Instant::now();
    assert!(!admitted_within(&fence, || None, NODE, grace).await);
    assert!(started.elapsed() >= grace);
}

/// A pin belongs to the leadership term that granted it.
#[test]
fn a_pin_from_an_earlier_term_does_not_count() {
    let granted_at = Instant::now();
    let fence = fence_granted_at(granted_at, true);
    let starved = granted_at + timing().lease;
    let status = lease_status_of(&fence, || Some(TERM + 1), NODE, starved);
    assert!(!status.admits_planning());
}

/// Active coverage progress keeps `admitted_with_progress` open past a single
/// stall window until a renewal grants the lease.
#[tokio::test]
async fn admission_wait_resets_deadline_while_progress_advances() {
    let fence = Arc::new(fence());
    assert!(fence.install_timing(timing()));
    let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let ticker_progress = Arc::clone(&progress);
    let renewer = Arc::clone(&fence);
    let task = tokio::spawn(async move {
        for step in 1..=5u64 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            ticker_progress.store(step, std::sync::atomic::Ordering::Release);
            renewer.holder().record_attempt(RenewAttempt::Withheld {
                leader_id: NODE,
                coverage: vec![GroupCoverage {
                    group_id: SEQUENCER_GROUP_ID,
                    through: step,
                }],
            });
        }
        renewer
            .holder()
            .install(Instant::now() + Duration::from_secs(5));
        renewer
            .holder()
            .record_attempt(RenewAttempt::Granted { leader_id: NODE });
    });

    let stall = Duration::from_millis(80);
    let ok = admitted_with_progress(
        &fence,
        || None,
        NODE,
        stall,
        Duration::from_millis(15),
        || {
            let mut m = BTreeMap::new();
            m.insert(
                SEQUENCER_GROUP_ID,
                progress.load(std::sync::atomic::Ordering::Acquire),
            );
            m
        },
    )
    .await;
    task.await.expect("ticker");
    assert!(ok, "progressing catch-up must not time out");
}

/// With zero progress across `stall_timeout`, `admitted_with_progress` fails.
#[tokio::test]
async fn admission_wait_fails_after_stall_with_no_progress() {
    let fence = fence();
    assert!(fence.install_timing(timing()));
    fence.holder().record_attempt(RenewAttempt::Withheld {
        leader_id: NODE,
        coverage: vec![GroupCoverage {
            group_id: SEQUENCER_GROUP_ID,
            through: 0,
        }],
    });
    let stall = Duration::from_millis(60);
    let started = Instant::now();
    let ok = admitted_with_progress(
        &fence,
        || None,
        NODE,
        stall,
        Duration::from_millis(15),
        || {
            let mut m = BTreeMap::new();
            m.insert(SEQUENCER_GROUP_ID, 0);
            m
        },
    )
    .await;
    assert!(!ok, "stalled admission must fail");
    assert!(started.elapsed() >= stall);
}
