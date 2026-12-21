use super::*;

#[test]
fn touching_lsns_merge_and_gaps_stay_open() {
    let mut set = LsnRanges::default();
    for lsn in [5, 7, 6, 10] {
        set.insert(lsn);
    }
    assert_eq!(
        set.to_ranges(),
        vec![
            LsnRange { start: 5, end: 7 },
            LsnRange { start: 10, end: 10 }
        ]
    );
    assert!(!set.contains(8), "a gap is never bridged");
    assert!(!set.contains(9));
    set.insert(9);
    set.insert(8);
    assert_eq!(set.range_count(), 1);
    assert_eq!(set.max(), Some(10));
}

#[test]
fn pruning_keeps_only_lsns_above_the_floor() {
    let mut set = LsnRanges::default();
    for lsn in [3, 4, 5, 9] {
        set.insert(lsn);
    }
    set.prune_through(4);
    assert!(!set.contains(4));
    assert!(set.contains(5));
    assert!(set.contains(9));
    set.prune_through(9);
    assert_eq!(set.range_count(), 0);
    set.insert(u64::MAX);
    set.prune_through(u64::MAX);
    assert_eq!(set.range_count(), 0);
}
