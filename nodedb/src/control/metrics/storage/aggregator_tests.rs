use std::collections::BTreeMap;

use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::control::metrics::storage::shares::GroupTotals;

const PERIOD: Duration = Duration::from_secs(30);

fn key() -> (DatabaseId, TenantId) {
    (DatabaseId::new(1), TenantId::new(1))
}

/// A share sampled at `at` of `(group, term, bytes)` rows.
fn share(at: Instant, rows: &[(u64, u64, u64)]) -> StorageShare {
    let groups: BTreeMap<u64, GroupTotals> = rows
        .iter()
        .map(|(group_id, term, bytes)| {
            let mut totals = TenantTotals::new();
            totals.insert(key(), *bytes);
            (
                *group_id,
                GroupTotals {
                    term: *term,
                    totals,
                },
            )
        })
        .collect();
    StorageShare {
        groups,
        led_vshards: Vec::new(),
        sampled_at: at,
    }
}

fn peers(asked: &[u64], required: &[u64]) -> Membership {
    Membership::Peers {
        asked: asked.to_vec(),
        required: required.to_vec(),
    }
}

fn bytes(outcome: &RoundOutcome) -> u64 {
    outcome.totals.get(&key()).copied().unwrap_or(0)
}

/// A node alone totals its own share, and the round is complete.
#[test]
fn a_single_node_equals_its_local_share() {
    let now = Instant::now();
    let local = share(now, &[(0, 0, 77)]);
    let mut aggregator = StorageAggregator::new(PERIOD);
    let outcome = aggregator.merge(&Membership::Alone, Vec::new(), Some(&local), now);
    assert!(outcome.complete);
    assert_eq!(outcome.totals, local.totals());
}

/// Per group, the highest term wins across the local share and peers.
#[test]
fn the_highest_term_wins_across_local_and_peers() {
    let now = Instant::now();
    let local = share(now, &[(1, 4, 120)]);
    let answers = vec![
        (2, Ok(Some(share(now, &[(1, 3, 100), (2, 3, 9)])))),
        (3, Ok(Some(share(now, &[(3, 1, 1)])))),
    ];
    let mut aggregator = StorageAggregator::new(PERIOD);
    let outcome = aggregator.merge(&peers(&[2, 3], &[2, 3]), answers, Some(&local), now);
    assert!(outcome.complete);
    assert_eq!(bytes(&outcome), 130, "group 1 counts once, from term 4");
}

/// An erroring peer is skipped: the others count, and the round is
/// incomplete until it reports.
#[test]
fn an_erroring_peer_is_skipped() {
    let now = Instant::now();
    let local = share(now, &[(1, 1, 10)]);
    let answers = vec![
        (2, Ok(Some(share(now, &[(2, 1, 20)])))),
        (
            3,
            Err(crate::Error::Dispatch {
                detail: "unreachable".into(),
            }),
        ),
    ];
    let mut aggregator = StorageAggregator::new(PERIOD);
    let outcome = aggregator.merge(&peers(&[2, 3], &[2, 3]), answers, Some(&local), now);
    assert!(!outcome.complete);
    assert_eq!(bytes(&outcome), 30);
}

/// A peer's last report holds through a failed round and drops after
/// three periods.
#[test]
fn a_stale_peer_drops_after_the_ttl() {
    let start = Instant::now();
    let membership = peers(&[2], &[2]);
    let mut aggregator = StorageAggregator::new(PERIOD);
    let answers = vec![(2, Ok(Some(share(start, &[(2, 1, 20)]))))];
    let local = share(start, &[(1, 1, 10)]);
    let outcome = aggregator.merge(&membership, answers, Some(&local), start);
    assert_eq!(bytes(&outcome), 30);

    let failed = || {
        vec![(
            2,
            Err(crate::Error::Dispatch {
                detail: "timeout".into(),
            }),
        )]
    };
    let later = start + PERIOD * 3;
    let local = share(later, &[(1, 1, 10)]);
    let outcome = aggregator.merge(&membership, failed(), Some(&local), later);
    assert!(outcome.complete, "the held report is still fresh");
    assert_eq!(bytes(&outcome), 30);

    let past = later + Duration::from_secs(1);
    let local = share(past, &[(1, 1, 10)]);
    let outcome = aggregator.merge(&membership, failed(), Some(&local), past);
    assert!(!outcome.complete);
    assert_eq!(bytes(&outcome), 10, "the stale report no longer counts");
}

/// A report of a peer that left the topology drops at once.
#[test]
fn a_departed_peer_drops() {
    let now = Instant::now();
    let mut aggregator = StorageAggregator::new(PERIOD);
    let answers = vec![(2, Ok(Some(share(now, &[(2, 1, 20)]))))];
    aggregator.merge(&peers(&[2], &[2]), answers, None, now);
    let local = share(now, &[(1, 1, 10)]);
    let outcome = aggregator.merge(&Membership::Alone, Vec::new(), Some(&local), now);
    assert_eq!(bytes(&outcome), 10);
}

/// A stale local share does not count, and the round is incomplete.
#[test]
fn a_stale_local_share_does_not_count() {
    let start = Instant::now();
    let local = share(start, &[(1, 1, 10)]);
    let mut aggregator = StorageAggregator::new(PERIOD);
    let now = start + PERIOD * 3 + Duration::from_secs(1);
    let outcome = aggregator.merge(&Membership::Alone, Vec::new(), Some(&local), now);
    assert!(!outcome.complete);
    assert!(outcome.totals.is_empty());
}

/// Routing with unknown peers never completes a round.
#[test]
fn unknown_membership_is_incomplete() {
    let now = Instant::now();
    let local = share(now, &[(1, 1, 10)]);
    let mut aggregator = StorageAggregator::new(PERIOD);
    let outcome = aggregator.merge(&Membership::Unknown, Vec::new(), Some(&local), now);
    assert!(!outcome.complete);
    assert_eq!(bytes(&outcome), 10);
}

#[test]
fn the_peer_timeout_never_exceeds_the_period() {
    assert_eq!(StorageAggregator::new(PERIOD).peer_timeout(), PEER_TIMEOUT);
    let short = Duration::from_millis(200);
    assert_eq!(StorageAggregator::new(short).peer_timeout(), short);
}
