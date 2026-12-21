use std::collections::BTreeMap;

use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::control::metrics::storage::shares::GroupTotals;

/// A share sampled at `at` of `(group, term, bytes)` rows, all bytes in
/// database 1, tenant 1.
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

fn key() -> (DatabaseId, TenantId) {
    (DatabaseId::new(1), TenantId::new(1))
}

fn bytes(totals: &TenantTotals) -> u64 {
    totals.get(&key()).copied().unwrap_or(0)
}

/// Disjoint groups sum.
#[test]
fn disjoint_groups_sum() {
    let now = Instant::now();
    let a = share(now, &[(1, 1, 100)]);
    let b = share(now, &[(2, 1, 30)]);
    assert_eq!(bytes(&cluster_totals([&a, &b])), 130);
}

/// A group in two shares counts once, from the higher term.
#[test]
fn the_highest_term_wins_per_group() {
    let now = Instant::now();
    let old_leader = share(now + Duration::from_secs(1), &[(1, 3, 100), (2, 3, 7)]);
    let new_leader = share(now, &[(1, 4, 120)]);
    let totals = cluster_totals([&old_leader, &new_leader]);
    assert_eq!(
        bytes(&totals),
        127,
        "group 1 from term 4, group 2 from term 3"
    );
    let reversed = cluster_totals([&new_leader, &old_leader]);
    assert_eq!(bytes(&reversed), 127, "the order of shares does not matter");
}

/// At equal terms the newer sample wins.
#[test]
fn a_tie_takes_the_newer_sample() {
    let now = Instant::now();
    let older = share(now, &[(1, 5, 10)]);
    let newer = share(now + Duration::from_secs(2), &[(1, 5, 11)]);
    assert_eq!(bytes(&cluster_totals([&older, &newer])), 11);
    assert_eq!(bytes(&cluster_totals([&newer, &older])), 11);
}

/// A led group with no bytes at a higher term zeroes the group.
#[test]
fn an_empty_group_at_a_higher_term_wins() {
    let now = Instant::now();
    let old_leader = share(now, &[(1, 2, 50)]);
    let mut new_leader = share(now, &[]);
    new_leader.groups.insert(
        1,
        GroupTotals {
            term: 3,
            totals: TenantTotals::new(),
        },
    );
    assert_eq!(bytes(&cluster_totals([&old_leader, &new_leader])), 0);
}

/// A node alone totals its own share.
#[test]
fn a_single_node_totals_its_own_share() {
    let local = share(Instant::now(), &[(0, 0, 42)]);
    assert_eq!(cluster_totals([&local]), local.totals());
}

/// A report ages out after the TTL, and a peer that left drops at once.
#[test]
fn stale_and_departed_reports_drop() {
    let start = Instant::now();
    let ttl = Duration::from_secs(90);
    let mut reports = PeerReports::default();
    reports.record(2, share(start, &[(1, 1, 10)]));
    reports.record(3, share(start + Duration::from_secs(60), &[(2, 1, 20)]));
    let members = [2, 3];

    reports.retain(&members, start + ttl, ttl);
    assert!(reports.holds(2) && reports.holds(3));

    reports.retain(&members, start + ttl + Duration::from_secs(1), ttl);
    assert!(!reports.holds(2), "the report of node 2 is past the TTL");
    assert!(reports.holds(3));
    let shares: Vec<&StorageShare> = reports.shares().collect();
    assert_eq!(bytes(&cluster_totals(shares)), 20);

    let only_two = [2];
    reports.retain(&only_two, start + Duration::from_secs(61), ttl);
    assert!(!reports.holds(3), "node 3 left the topology");
}
