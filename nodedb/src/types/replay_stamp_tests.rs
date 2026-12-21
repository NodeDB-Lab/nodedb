use super::*;

fn stamp(prefix: u64, ranges: &[(u64, u64)]) -> ReplayStamp {
    ReplayStamp {
        prefix,
        applied_above: ranges
            .iter()
            .map(|&(start, end)| LsnRange { start, end })
            .collect(),
    }
}

#[test]
fn the_prefix_and_the_applied_ranges_skip_and_nothing_else_does() {
    let stamp = stamp(10, &[(12, 13), (20, 20)]);
    for lsn in [1, 10, 12, 13, 20] {
        assert!(stamp.skips(lsn), "{lsn} is held by the artifact");
    }
    for lsn in [11, 14, 19, 21, u64::MAX] {
        assert!(!stamp.skips(lsn), "{lsn} must replay");
    }
}

#[test]
fn a_lower_record_in_flight_at_the_stamp_replays() {
    // Record 11 was still on its way when 12 applied and the checkpoint
    // was written. A max-applied stamp at 12 would skip it.
    let stamp = stamp(10, &[(12, 12)]);
    assert!(!stamp.skips(11));
    assert!(stamp.skips(12));
}

#[test]
fn a_prefix_only_stamp_skips_through_its_prefix() {
    let stamp = ReplayStamp::through(100);
    assert!(stamp.skips(100));
    assert!(!stamp.skips(101));
    assert!(!ReplayStamp::default().skips(1));
}

#[test]
fn the_highest_named_lsn_is_the_last_range_end_or_the_prefix() {
    assert_eq!(stamp(10, &[(12, 13), (20, 21)]).highest(), 21);
    assert_eq!(ReplayStamp::through(7).highest(), 7);
}

#[test]
fn a_union_names_what_either_stamp_names_and_nothing_else() {
    let a = stamp(10, &[(14, 15), (30, 30)]);
    let b = stamp(12, &[(16, 18), (25, 26), (40, 41)]);
    let u = a.union(&b);
    assert_eq!(u, stamp(12, &[(14, 18), (25, 26), (30, 30), (40, 41)]));
    assert!(u.validate().is_ok());
    for lsn in 0..=45 {
        assert_eq!(u.skips(lsn), a.skips(lsn) || b.skips(lsn), "lsn {lsn}");
    }
}

#[test]
fn a_naming_stamp_names_its_one_record() {
    let stamp = ReplayStamp::naming(9);
    assert!(stamp.validate().is_ok());
    assert!(stamp.skips(9));
    assert!(!stamp.skips(8) && !stamp.skips(10));
}

#[test]
fn a_union_folds_ranges_that_reach_the_prefix_into_it() {
    let u = stamp(10, &[(11, 12), (20, 20)]).union(&stamp(5, &[(8, 14)]));
    assert_eq!(u, stamp(14, &[(20, 20)]));
    assert_eq!(
        ReplayStamp::through(9).union(&ReplayStamp::default()),
        ReplayStamp::through(9)
    );
}

#[test]
fn a_malformed_stamp_is_refused() {
    assert!(stamp(10, &[(12, 13), (20, 20)]).validate().is_ok());
    assert_eq!(
        stamp(10, &[(13, 12)]).validate(),
        Err(InvalidReplayStamp::Inverted { start: 13, end: 12 })
    );
    assert!(matches!(
        stamp(10, &[(9, 12)]).validate(),
        Err(InvalidReplayStamp::NotAbovePrefix { .. })
    ));
    assert!(matches!(
        stamp(10, &[(12, 14), (15, 16)]).validate(),
        Err(InvalidReplayStamp::OutOfOrder { .. })
    ));
    assert!(matches!(
        stamp(10, &[(20, 21), (12, 13)]).validate(),
        Err(InvalidReplayStamp::OutOfOrder { .. })
    ));
}
