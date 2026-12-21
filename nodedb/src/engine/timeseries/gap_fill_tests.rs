use super::*;

fn agg(val: f64) -> AggResult {
    AggResult {
        count: 1,
        sum: val,
        min: val,
        max: val,
        first: val,
        last: val,
    }
}

#[test]
fn no_gaps() {
    let buckets = vec![(0, agg(1.0)), (100, agg(2.0)), (200, agg(3.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Null).unwrap();
    assert_eq!(filled.len(), 3);
    assert_eq!(filled[0].1.sum, 1.0);
    assert_eq!(filled[2].1.sum, 3.0);
}

#[test]
fn null_fill() {
    let buckets = vec![(0, agg(1.0)), (200, agg(3.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Null).unwrap();
    assert_eq!(filled.len(), 3);
    assert_eq!(filled[1].0, 100); // Gap bucket
    assert_eq!(filled[1].1.count, 0); // Null-filled
    assert!(filled[1].1.min.is_nan());
}

#[test]
fn prev_fill_strategy() {
    let buckets = vec![(0, agg(10.0)), (200, agg(30.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Prev).unwrap();
    assert_eq!(filled.len(), 3);
    assert_eq!(filled[1].1.sum, 10.0); // Carried forward from bucket 0
}

#[test]
fn linear_fill_strategy() {
    let buckets = vec![(0, agg(10.0)), (200, agg(30.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Linear).unwrap();
    assert_eq!(filled.len(), 3);
    // Linear interpolation: 10 + 0.5 * (30 - 10) = 20
    assert!((filled[1].1.sum - 20.0).abs() < 1e-10);
}

#[test]
fn literal_fill() {
    let buckets = vec![(0, agg(1.0)), (200, agg(3.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Literal(99.0)).unwrap();
    assert_eq!(filled[1].1.sum, 99.0);
}

#[test]
fn leading_gap_prev() {
    // No data at start.
    let buckets = vec![(200, agg(5.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Prev).unwrap();
    assert_eq!(filled.len(), 3);
    // Leading gaps with Prev: no prior value, should be null.
    assert_eq!(filled[0].1.count, 0);
    assert_eq!(filled[1].1.count, 0);
    assert_eq!(filled[2].1.sum, 5.0);
}

#[test]
fn trailing_gap_linear() {
    // No data at end.
    let buckets = vec![(0, agg(10.0))];
    let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Linear).unwrap();
    assert_eq!(filled.len(), 3);
    // Trailing gaps with Linear: flat extrapolation from last.
    assert_eq!(filled[1].1.sum, 10.0);
    assert_eq!(filled[2].1.sum, 10.0);
}

#[test]
fn parse_strategies() {
    assert_eq!(GapFillStrategy::parse("null"), Some(GapFillStrategy::Null));
    assert_eq!(GapFillStrategy::parse("prev"), Some(GapFillStrategy::Prev));
    assert_eq!(GapFillStrategy::parse("LOCF"), Some(GapFillStrategy::Prev));
    assert_eq!(
        GapFillStrategy::parse("linear"),
        Some(GapFillStrategy::Linear)
    );
    assert_eq!(
        GapFillStrategy::parse("42.5"),
        Some(GapFillStrategy::Literal(42.5))
    );
    assert_eq!(GapFillStrategy::parse("not_a_strategy"), None);
}

#[test]
fn align_bucket_boundary() {
    assert_eq!(align_bucket(150, 100).unwrap(), 100);
    assert_eq!(align_bucket(200, 100).unwrap(), 200);
    assert_eq!(align_bucket(0, 100).unwrap(), 0);
}

#[test]
fn gap_fill_rejects_exceeding_max_buckets() {
    let at_limit = gap_fill_buckets(&[], 0, MAX_BUCKETS as i64, 1, GapFillStrategy::Null).unwrap();
    assert_eq!(at_limit.len(), MAX_BUCKETS);

    let err =
        gap_fill_buckets(&[], 0, (MAX_BUCKETS + 1) as i64, 1, GapFillStrategy::Null).unwrap_err();
    assert!(matches!(err, crate::Error::LimitExceeded { .. }));
}

#[test]
fn align_bucket_i64_min_pow2_and_non_pow2() {
    assert_eq!(align_bucket(i64::MIN, 64).unwrap(), i64::MIN);
    let filled =
        gap_fill_buckets(&[], i64::MIN, i64::MIN + 128, 64, GapFillStrategy::Null).unwrap();
    assert_eq!(filled.len(), 2);
    assert_eq!(filled[0].0, i64::MIN);

    let err = align_bucket(i64::MIN, 100).unwrap_err();
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
    let err_fill =
        gap_fill_buckets(&[], i64::MIN, i64::MIN + 100, 100, GapFillStrategy::Null).unwrap_err();
    assert!(matches!(
        err_fill,
        crate::Error::NumericValueOutOfRange { .. }
    ));
}

#[test]
fn gap_fill_i64_max_does_not_overflow() {
    let start = i64::MAX - 50;
    let first = align_bucket(start, 100).unwrap();
    let filled = gap_fill_buckets(&[], start, i64::MAX, 100, GapFillStrategy::Linear).unwrap();
    assert_eq!(filled.len(), 2);
    assert_eq!(filled[0].0, first);
    assert_eq!(filled[1].0, first + 100);
}
