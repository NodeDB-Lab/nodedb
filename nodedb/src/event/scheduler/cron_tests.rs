use super::*;

#[test]
fn parse_wildcard() {
    let e = CronExpr::parse("* * * * *").unwrap();
    assert_eq!(e.minutes.len(), 60);
    assert_eq!(e.hours.len(), 24);
}

#[test]
fn parse_specific() {
    let e = CronExpr::parse("0 0 * * *").unwrap();
    assert_eq!(e.minutes, BTreeSet::from([0]));
    assert_eq!(e.hours, BTreeSet::from([0]));
}

#[test]
fn parse_step() {
    let e = CronExpr::parse("*/15 * * * *").unwrap();
    assert_eq!(e.minutes, BTreeSet::from([0, 15, 30, 45]));
}

#[test]
fn parse_range() {
    let e = CronExpr::parse("* 9-17 * * *").unwrap();
    assert_eq!(e.hours.len(), 9); // 9,10,11,12,13,14,15,16,17
    assert!(e.hours.contains(&9));
    assert!(e.hours.contains(&17));
}

#[test]
fn parse_list() {
    let e = CronExpr::parse("0,30 * * * *").unwrap();
    assert_eq!(e.minutes, BTreeSet::from([0, 30]));
}

#[test]
fn parse_range_with_step() {
    let e = CronExpr::parse("1-10/3 * * * *").unwrap();
    assert_eq!(e.minutes, BTreeSet::from([1, 4, 7, 10]));
}

#[test]
fn parse_error_wrong_field_count() {
    assert!(CronExpr::parse("* * *").is_err());
}

#[test]
fn matches_midnight_daily() {
    let e = CronExpr::parse("0 0 * * *").unwrap();
    assert!(e.matches(0, 0, 15, 3, 2));
    assert!(!e.matches(1, 0, 15, 3, 2));
    assert!(!e.matches(0, 1, 15, 3, 2));
}

#[test]
fn epoch_to_fields_known_date() {
    // 2024-01-01 00:00:00 UTC = 1704067200
    let (min, hour, day, month, weekday) = epoch_to_fields(1_704_067_200);
    assert_eq!(min, 0);
    assert_eq!(hour, 0);
    assert_eq!(day, 1);
    assert_eq!(month, 1);
    assert_eq!(weekday, 1); // Monday
}

#[test]
fn matches_epoch_works() {
    let e = CronExpr::parse("0 0 1 1 *").unwrap(); // Jan 1 at midnight
    assert!(e.matches_epoch(1_704_067_200)); // 2024-01-01 00:00 UTC
}

#[test]
fn matches_epoch_with_offset_zero_equals_matches_epoch() {
    // matches_epoch_with_offset(t, 0) must equal matches_epoch(t) for all t.
    let e = CronExpr::parse("*/15 9-17 * * 1-5").unwrap();
    for epoch in [0u64, 60, 1_704_067_200, 1_704_092_400, 1_704_153_600] {
        assert_eq!(
            e.matches_epoch_with_offset(epoch, 0),
            e.matches_epoch(epoch),
            "mismatch at epoch {epoch}"
        );
    }
}

#[test]
fn matches_epoch_with_offset_positive_shift() {
    // "0 12 * * *" fires at 12:00 local.
    // With UTC+05:00 (19800 seconds), local 12:00 = UTC 07:00.
    // 2024-01-01 07:00:00 UTC = 1704067200 (midnight) + 7*3600 = 1704092400
    let e = CronExpr::parse("0 12 * * *").unwrap();
    let utc_07_00 = 1_704_067_200u64 + 7 * 3600;
    assert!(e.matches_epoch_with_offset(utc_07_00, 5 * 3600));
    // Should NOT match at 12:00 UTC when offset is +05:00 (that would be 17:00 local).
    let utc_12_00 = 1_704_067_200u64 + 12 * 3600;
    assert!(!e.matches_epoch_with_offset(utc_12_00, 5 * 3600));
}

#[test]
fn matches_epoch_with_offset_negative_shift() {
    // "0 12 * * *" fires at 12:00 local.
    // With UTC-05:00 (-18000 seconds), local 12:00 = UTC 17:00.
    let e = CronExpr::parse("0 12 * * *").unwrap();
    let utc_17_00 = 1_704_067_200u64 + 17 * 3600;
    assert!(e.matches_epoch_with_offset(utc_17_00, -5 * 3600));
    // Should NOT match at 12:00 UTC (that's 07:00 local when offset is -05:00).
    let utc_12_00 = 1_704_067_200u64 + 12 * 3600;
    assert!(!e.matches_epoch_with_offset(utc_12_00, -5 * 3600));
}

#[test]
fn next_fire_after_with_offset_returns_utc() {
    // "0 12 * * *" with +05:00 offset: next fire after 2024-01-01 00:00 UTC
    // is 2024-01-01 07:00 UTC (= 12:00 local).
    let e = CronExpr::parse("0 12 * * *").unwrap();
    let after = 1_704_067_200u64; // 2024-01-01 00:00 UTC
    let next = e.next_fire_after_with_offset(after, 5 * 3600).unwrap();
    // Expected: 07:00 UTC
    assert_eq!(next, after + 7 * 3600);
}
