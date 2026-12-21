use super::*;

const LEASE: Duration = Duration::from_millis(150);

fn cover(group_id: u64, through: u64) -> GroupCoverage {
    GroupCoverage { group_id, through }
}

/// A table past the window of earlier leaders' leases.
fn settled_table(start: Instant) -> LeaseTable {
    let mut table = LeaseTable::new(4, start);
    table.load_floors(&[cover(0, 10)]);
    table
}

#[test]
fn nothing_is_granted_or_released_before_the_floors_load() {
    let now = Instant::now();
    let mut table = LeaseTable::new(1, now);
    assert_eq!(
        table.renew(2, &[cover(0, 99)], now, LEASE),
        RenewDecision::Withheld
    );
    assert_eq!(table.barrier(&[], now, LEASE), BarrierState::NotReady);
}

#[test]
fn the_shortfall_names_each_uncovered_floor() {
    let mut table = settled_table(Instant::now());
    table.raise_floors(&[cover(7, 19)]);
    assert_eq!(
        table.shortfall(&[cover(0, 10), cover(7, 12)]),
        vec![(7, 19, Some(12))]
    );
    assert_eq!(table.shortfall(&[cover(7, 19)]), vec![(0, 10, None)]);
    assert!(table.shortfall(&[cover(0, 10), cover(7, 19)]).is_empty());
}

#[test]
fn a_report_below_a_floor_is_withheld() {
    let start = Instant::now();
    let mut table = settled_table(start);
    assert_eq!(
        table.renew(2, &[cover(0, 9)], start, LEASE),
        RenewDecision::Withheld
    );
    assert_eq!(
        table.renew(2, &[cover(0, 10)], start, LEASE),
        RenewDecision::Granted
    );
    // A group the report omits counts as uncovered.
    table.raise_floors(&[cover(5, 1)]);
    assert_eq!(
        table.renew(2, &[cover(0, 10)], start, LEASE),
        RenewDecision::Withheld
    );
}

#[test]
fn a_barrier_waits_out_the_leases_of_earlier_leaders() {
    let start = Instant::now();
    let table = settled_table(start);
    assert_eq!(
        table.barrier(&[cover(0, 5)], start, LEASE),
        BarrierState::Waiting {
            until: Some(start + LEASE)
        }
    );
    assert_eq!(
        table.barrier(&[cover(0, 5)], start + LEASE, LEASE),
        BarrierState::Released
    );
}

#[test]
fn a_barrier_releases_on_coverage_or_expiry() {
    let start = Instant::now();
    let mut table = settled_table(start);
    let now = start + LEASE;
    assert_eq!(
        table.renew(2, &[cover(0, 10)], now, LEASE),
        RenewDecision::Granted
    );
    let target = [cover(0, 12)];
    table.raise_floors(&target);
    // Node 2 holds a lease and has not covered index 12.
    assert_eq!(
        table.barrier(&target, now, LEASE),
        BarrierState::Waiting {
            until: Some(now + LEASE)
        }
    );
    // Its renewal below the new floor is withheld, and its lease is not
    // extended.
    assert_eq!(
        table.renew(2, &[cover(0, 11)], now, LEASE),
        RenewDecision::Withheld
    );
    // Covering the target releases the barrier at once.
    assert_eq!(
        table.renew(2, &[cover(0, 12)], now, LEASE),
        RenewDecision::Granted
    );
    assert_eq!(table.barrier(&target, now, LEASE), BarrierState::Released);

    // A node that never covers releases the barrier when its lease ends.
    let later = [cover(0, 20)];
    table.raise_floors(&later);
    assert_eq!(
        table.barrier(&later, now, LEASE),
        BarrierState::Waiting {
            until: Some(now + LEASE)
        }
    );
    assert_eq!(
        table.barrier(&later, now + LEASE, LEASE),
        BarrierState::Released
    );
    // Once expired, it gets no lease back without covering the floor.
    assert_eq!(
        table.renew(2, &[cover(0, 12)], now + LEASE, LEASE),
        RenewDecision::Withheld
    );
}

/// A pinned lease holds a barrier past its bounded expiry. Its renewal
/// can run arbitrarily late without any barrier releasing behind it.
#[test]
fn a_pinned_lease_holds_a_barrier_past_its_expiry() {
    let start = Instant::now();
    let mut table = settled_table(start);
    let now = start + LEASE;
    table.observe_sole_voter(true);
    assert_eq!(
        table.renew(1, &[cover(0, 10)], now, LEASE),
        RenewDecision::Granted
    );
    table.pin(1);
    let target = [cover(0, 12)];
    table.raise_floors(&target);

    // Ten lease durations pass with no renewal. The bounded lease ended
    // long ago, but the barrier still waits for node 1.
    let starved = now + LEASE * 10;
    table.observe_sole_voter(true);
    assert_eq!(
        table.barrier(&target, starved, LEASE),
        BarrierState::Waiting { until: None }
    );

    // A late renewal that covers the target releases it.
    assert_eq!(
        table.renew(1, &[cover(0, 12)], starved, LEASE),
        RenewDecision::Granted
    );
    assert_eq!(
        table.barrier(&target, starved, LEASE),
        BarrierState::Released
    );
}

/// Once the leader is not the only voter, the pin ends and the lease
/// expires on the clock again.
#[test]
fn a_second_voter_ends_the_pin() {
    let start = Instant::now();
    let mut table = settled_table(start);
    let now = start + LEASE;
    assert_eq!(
        table.renew(1, &[cover(0, 10)], now, LEASE),
        RenewDecision::Granted
    );
    table.pin(1);
    assert!(table.is_pinned(1));
    let target = [cover(0, 12)];
    table.raise_floors(&target);

    let starved = now + LEASE * 10;
    table.observe_sole_voter(false);
    assert!(!table.is_pinned(1));
    assert_eq!(
        table.barrier(&target, starved, LEASE),
        BarrierState::Released
    );
}

#[test]
fn holder_covers_reflects_latest_reported_coverage() {
    let start = Instant::now();
    let mut table = settled_table(start);
    let target = [cover(0, 12)];
    assert!(!table.holder_covers(1, &target));

    table.renew(1, &[cover(0, 11)], start, LEASE);
    assert!(!table.holder_covers(1, &target));

    table.renew(1, &[cover(0, 12)], start, LEASE);
    assert!(table.holder_covers(1, &target));
}
