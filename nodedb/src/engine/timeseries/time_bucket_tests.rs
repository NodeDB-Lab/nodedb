use super::*;

#[test]
fn time_bucket_hour() {
    // 2024-01-01 01:30:00 UTC → 2024-01-01 01:00:00 UTC
    let ts = 1_704_070_800_000i64; // 2024-01-01 01:00:00
    let ts_mid = ts + 30 * 60_000; // +30min
    assert_eq!(time_bucket(3_600_000, ts_mid), ts);
}

#[test]
fn time_bucket_5min() {
    let base = 1_704_067_200_000i64; // 2024-01-01 00:00:00
    assert_eq!(time_bucket(300_000, base + 120_000), base); // +2min → floor to 0:00
    assert_eq!(time_bucket(300_000, base + 360_000), base + 300_000); // +6min → floor to 0:05
}

#[test]
fn time_bucket_day() {
    let day_ms = 86_400_000i64;
    let ts = day_ms * 5 + 43_200_000; // day 5 at noon
    assert_eq!(time_bucket(day_ms, ts), day_ms * 5);
}

#[test]
fn parse_interval() {
    assert_eq!(parse_interval_ms("5m").unwrap(), 300_000);
    assert_eq!(parse_interval_ms("1h").unwrap(), 3_600_000);
    assert_eq!(parse_interval_ms("1d").unwrap(), 86_400_000);
    assert_eq!(parse_interval_ms("2w").unwrap(), 2 * 604_800_000);
    assert!(parse_interval_ms("0m").is_err());
    assert!(parse_interval_ms("").is_err());
}

#[test]
fn generate_buckets_basic() {
    let buckets = generate_buckets(0, 300_000, 60_000).unwrap();
    assert_eq!(buckets, vec![0, 60_000, 120_000, 180_000, 240_000, 300_000]);
}

#[test]
fn generate_buckets_inverted_range_returns_empty() {
    assert!(generate_buckets(200, 100, 500).unwrap().is_empty());
    assert!(generate_buckets(100, 0, 10).unwrap().is_empty());
}

#[test]
fn generate_buckets_rejects_exceeding_max_buckets() {
    let at_limit = generate_buckets(0, (MAX_BUCKETS - 1) as i64, 1).unwrap();
    assert_eq!(at_limit.len(), MAX_BUCKETS);

    let err = generate_buckets(0, MAX_BUCKETS as i64, 1).unwrap_err();
    assert!(matches!(err, crate::Error::LimitExceeded { .. }));
}

#[test]
fn generate_buckets_i64_max_does_not_overflow() {
    let start = i64::MAX - 50;
    let first = time_bucket(100, start);
    let buckets = generate_buckets(start, i64::MAX, 100).unwrap();
    assert_eq!(buckets, vec![first, first + 100]);
}

#[test]
fn generate_buckets_i64_min_does_not_underflow() {
    let buckets = generate_buckets(i64::MIN, i64::MIN + 200, 100).unwrap();
    assert!(!buckets.is_empty());
}

#[test]
fn fill_prev() {
    let mut data = vec![
        (0, Some(1.0)),
        (1, None),
        (2, None),
        (3, Some(4.0)),
        (4, None),
    ];
    apply_fill(&mut data, &FillStrategy::Prev);
    assert_eq!(data[1].1, Some(1.0));
    assert_eq!(data[2].1, Some(1.0));
    assert_eq!(data[4].1, Some(4.0));
}

#[test]
fn fill_constant() {
    let mut data = vec![(0, Some(1.0)), (1, None), (2, Some(3.0))];
    apply_fill(&mut data, &FillStrategy::Constant(0.0));
    assert_eq!(data[1].1, Some(0.0));
}

#[test]
fn fill_linear() {
    let mut data = vec![(0, Some(10.0)), (1, None), (2, None), (3, Some(40.0))];
    apply_fill(&mut data, &FillStrategy::Linear);
    // Linear interpolation: 10 → 40 over 4 steps.
    assert!(data[1].1.is_some());
    assert!(data[2].1.is_some());
    // Values should be between 10 and 40.
    let v1 = data[1].1.unwrap();
    let v2 = data[2].1.unwrap();
    assert!(v1 > 10.0 && v1 < 40.0);
    assert!(v2 > v1 && v2 < 40.0);
}

#[test]
fn latest_by_key_basic() {
    let data = vec![
        (100, "host-a", 1.0),
        (200, "host-b", 2.0),
        (300, "host-a", 3.0),
        (150, "host-b", 2.5),
    ];
    let latest = latest_by_key(&data);
    assert_eq!(latest.len(), 2);
    // host-a latest at ts=300, host-b latest at ts=200.
    let a = latest.iter().find(|(_, k, _)| *k == "host-a").unwrap();
    assert_eq!(a.0, 300);
    assert!((a.2 - 3.0f64).abs() < f64::EPSILON);
    let b = latest.iter().find(|(_, k, _)| *k == "host-b").unwrap();
    assert_eq!(b.0, 200);
}
