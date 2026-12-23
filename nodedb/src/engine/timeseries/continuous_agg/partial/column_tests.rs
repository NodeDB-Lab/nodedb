use super::*;

const ABOVE: i64 = 9_007_199_254_740_993;
const AT: i64 = 9_007_199_254_740_992;

#[test]
fn integers_past_two_pow_53_stay_exact() {
    let mut c = ColumnPartial::default();
    c.add_int(2, ABOVE);
    c.add_int(1, AT);
    assert_eq!(c.sum.sum().unwrap(), Value::Integer(ABOVE + AT));
    assert_eq!(c.min, Some(Value::Integer(AT)));
    assert_eq!(c.max, Some(Value::Integer(ABOVE)));
    assert_eq!(
        c.first.as_ref().map(|f| &f.value),
        Some(&Value::Integer(AT))
    );
    assert_eq!(
        c.last.as_ref().map(|l| &l.value),
        Some(&Value::Integer(ABOVE))
    );
}

#[test]
fn merge_equals_single_pass() {
    let cells = [ABOVE, AT, i64::MAX, 1_700_000_000_000_000_001];
    let mut single = ColumnPartial::default();
    for (ts, v) in cells.iter().enumerate() {
        single.add_int(ts as i64, *v);
    }
    let mut a = ColumnPartial::default();
    let mut b = ColumnPartial::default();
    for (ts, v) in cells.iter().enumerate() {
        let part = if ts % 2 == 0 { &mut a } else { &mut b };
        part.add_int(ts as i64, *v);
    }
    b.merge(&a);
    assert_eq!(b.sum, single.sum);
    assert_eq!(b.min, single.min);
    assert_eq!(b.max, single.max);
    assert_eq!(b.first, single.first);
    assert_eq!(b.last, single.last);
}

/// A stored NaN is a value, not NULL: it counts, SUM is NaN, and MAX is NaN
/// since NaN sorts above every number. Every NaN is one distinct value.
/// Rejects a count of 1, a SUM of 4 and a MAX of 4.
///
/// Mutation: return early from `add_float` on a NaN.
#[test]
fn a_stored_nan_feeds_the_state_as_a_value() {
    let mut c = ColumnPartial::with_sketches(&[AggFunction::CountDistinct]);
    c.add_float(1, f64::NAN);
    c.add_float(2, 4.0);
    c.add_float(3, f64::from_bits(f64::NAN.to_bits() | 3));
    assert_eq!(c.sum.count(), 3);
    assert!(matches!(c.sum.sum().unwrap(), Value::Float(f) if f.is_nan()));
    assert_eq!(c.min, Some(Value::Float(4.0)));
    assert!(matches!(c.max, Some(Value::Float(f)) if f.is_nan()));
    assert_eq!(c.first.as_ref().map(|f| f.ts), Some(1));
    assert_eq!(c.last.as_ref().map(|l| l.ts), Some(3));
    let hll = c.hll.as_ref().map_or(0.0, HyperLogLog::estimate);
    assert!((1.5..2.5).contains(&hll), "NaN and 4, estimate {hll}");
}

#[test]
fn distinct_integers_above_two_pow_53_count_apart() {
    let mut c = ColumnPartial::with_sketches(&[AggFunction::CountDistinct]);
    c.add_int(0, ABOVE);
    c.add_int(1, AT);
    let estimate = c.hll.as_ref().map_or(0.0, HyperLogLog::estimate);
    assert!(estimate > 1.5, "two distinct values, estimate {estimate}");
}

#[test]
fn text_uuid_bool_feed_hll_without_touching_numeric_sum() {
    let mut c = ColumnPartial::with_sketches(&[AggFunction::CountDistinct]);
    c.add_text(1, "alpha");
    c.add_text(2, "beta");
    c.add_text(3, "alpha");
    assert_eq!(c.sum.count(), 0);
    assert_eq!(c.hll.as_ref().map_or(0, |h| h.estimate().round() as i64), 2);

    let mut u = ColumnPartial::with_sketches(&[AggFunction::CountDistinct]);
    let id1 = [1u8; 16];
    let id2 = [2u8; 16];
    u.add_uuid(1, id1);
    u.add_uuid(2, id1);
    u.add_uuid(3, id2);
    assert_eq!(u.sum.count(), 0);
    assert_eq!(u.hll.as_ref().map_or(0, |h| h.estimate().round() as i64), 2);

    let mut b = ColumnPartial::with_sketches(&[AggFunction::CountDistinct]);
    b.add_bool(1, true);
    b.add_bool(2, true);
    assert_eq!(b.hll.as_ref().map_or(0, |h| h.estimate().round() as i64), 1);
    b.add_bool(3, false);
    assert_eq!(b.hll.as_ref().map_or(0, |h| h.estimate().round() as i64), 2);
}
