use super::*;

#[test]
fn adjacent_and_unowned_gaps_merge_into_one_range() {
    let owners = BTreeMap::new();
    let mut closed = ClosedLsns::default();
    for lsn in [5, 7, 6, 10] {
        closed.insert(lsn, &owners);
    }
    assert_eq!(closed.range_count(), 1);
    assert!(
        closed.contains(8),
        "an unowned gap LSN is refused like a closed one"
    );
    assert!(!closed.contains(11));
}

#[test]
fn a_live_owned_lsn_splits_the_ranges() {
    let owners = BTreeMap::from([(8, 1)]);
    let mut closed = ClosedLsns::default();
    closed.insert(5, &owners);
    closed.insert(10, &owners);
    assert_eq!(closed.range_count(), 2);
    assert!(!closed.contains(8));
}

#[test]
fn pruning_keeps_only_lsns_above_the_floor() {
    let owners = BTreeMap::new();
    let mut closed = ClosedLsns::default();
    closed.insert(5, &owners);
    closed.insert(9, &owners);
    closed.prune_through(7);
    assert!(!closed.contains(7));
    assert!(closed.contains(8));
    assert!(closed.contains(9));
    closed.prune_through(9);
    assert_eq!(closed.range_count(), 0);
}
